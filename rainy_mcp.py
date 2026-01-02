#!/usr/bin/env python3
"""
Rainy MCP Server - 真正的 SSE MCP 实现

实现符合 MCP (Model Context Protocol) 规范的 SSE 传输层：
- GET /sse: 建立 EventSource 长连接
- POST /messages: 接收客户端 JSON-RPC 消息
"""

import argparse
import asyncio
import json
import logging
import os
import subprocess
import sys
import signal
import platform
import uuid
import time
import inspect
from typing import Dict, List, Optional, Any, Callable, Union, get_type_hints
from dataclasses import dataclass, field
from datetime import datetime
from collections import Counter

import uvicorn
from starlette.applications import Starlette
from starlette.routing import Route
from starlette.responses import HTMLResponse, JSONResponse, Response, StreamingResponse
from starlette.requests import Request
from starlette.middleware import Middleware
from starlette.middleware.cors import CORSMiddleware

# ============================================================================
# 日志配置
# ============================================================================

class CustomFormatter(logging.Formatter):
    """自定义日志格式器，带颜色"""
    
    grey = "\x1b[38;21m"
    blue = "\x1b[38;5;39m"
    yellow = "\x1b[38;5;226m"
    red = "\x1b[38;5;196m"
    bold_red = "\x1b[31;1m"
    reset = "\x1b[0m"

    def __init__(self):
        super().__init__()
        self.fmt = "%(asctime)s %(levelname)s: %(message)s"
        self.FORMATS = {
            logging.DEBUG: self.grey + self.fmt + self.reset,
            logging.INFO: self.blue + self.fmt + self.reset,
            logging.WARNING: self.yellow + self.fmt + self.reset,
            logging.ERROR: self.red + self.fmt + self.reset,
            logging.CRITICAL: self.bold_red + self.fmt + self.reset
        }

    def format(self, record):
        log_fmt = self.FORMATS.get(record.levelno)
        formatter = logging.Formatter(log_fmt, datefmt="%H:%M:%S")
        return formatter.format(record)

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)
ch = logging.StreamHandler()
ch.setLevel(logging.INFO)
ch.setFormatter(CustomFormatter())
logger.addHandler(ch)

# ============================================================================
# MCP 会话管理
# ============================================================================

@dataclass
class MCPSession:
    """MCP 会话，管理单个客户端连接的生命周期"""
    session_id: str
    message_queue: asyncio.Queue = field(default_factory=asyncio.Queue)
    created_at: float = field(default_factory=time.time)
    last_active: float = field(default_factory=time.time)
    initialized: bool = False
    client_info: Optional[Dict] = None
    
    def touch(self):
        """更新最后活跃时间"""
        self.last_active = time.time()
    
    def is_expired(self, timeout: float = 300) -> bool:
        """检查会话是否超时（默认5分钟）"""
        return time.time() - self.last_active > timeout


class SessionManager:
    """会话管理器，处理所有活跃会话"""
    
    def __init__(self, session_timeout: float = 300):
        self.sessions: Dict[str, MCPSession] = {}
        self.session_timeout = session_timeout
        self._cleanup_task: Optional[asyncio.Task] = None
    
    def create_session(self) -> MCPSession:
        """创建新会话"""
        session_id = str(uuid.uuid4())
        session = MCPSession(session_id=session_id)
        self.sessions[session_id] = session
        logger.info(f"创建新会话: {session_id}")
        return session
    
    def get_session(self, session_id: str) -> Optional[MCPSession]:
        """获取会话"""
        session = self.sessions.get(session_id)
        if session:
            session.touch()
        return session
    
    def remove_session(self, session_id: str):
        """移除会话"""
        if session_id in self.sessions:
            del self.sessions[session_id]
            logger.info(f"移除会话: {session_id}")
    
    async def start_cleanup_task(self):
        """启动定期清理任务"""
        self._cleanup_task = asyncio.create_task(self._cleanup_loop())
    
    async def stop_cleanup_task(self):
        """停止清理任务"""
        if self._cleanup_task:
            self._cleanup_task.cancel()
            try:
                await self._cleanup_task
            except asyncio.CancelledError:
                pass
    
    async def _cleanup_loop(self):
        """定期清理过期会话"""
        while True:
            try:
                await asyncio.sleep(60)  # 每分钟检查一次
                expired = [
                    sid for sid, session in self.sessions.items()
                    if session.is_expired(self.session_timeout)
                ]
                for sid in expired:
                    self.remove_session(sid)
                    logger.info(f"清理过期会话: {sid}")
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"清理会话时出错: {e}")

# ============================================================================
# MCP 工具注册
# ============================================================================

@dataclass
class MCPTool:
    """MCP 工具定义"""
    name: str
    description: str
    input_schema: Dict[str, Any]
    handler: Callable


class ToolRegistry:
    """工具注册表"""
    
    def __init__(self):
        self.tools: Dict[str, MCPTool] = {}
    
    def register(self, name: str, description: str, handler: Callable, 
                 input_schema: Optional[Dict] = None):
        """注册工具"""
        # 如果没有提供 schema，从函数签名自动生成
        if input_schema is None:
            input_schema = self._generate_schema(handler)
        
        self.tools[name] = MCPTool(
            name=name,
            description=description,
            input_schema=input_schema,
            handler=handler
        )
        logger.debug(f"注册工具: {name}")
    
    def _generate_schema(self, func: Callable) -> Dict[str, Any]:
        """从函数签名生成 JSON Schema"""
        sig = inspect.signature(func)
        hints = get_type_hints(func) if hasattr(func, '__annotations__') else {}
        
        properties = {}
        required = []
        
        for param_name, param in sig.parameters.items():
            if param_name == 'self':
                continue
            
            param_type = hints.get(param_name, str)
            json_type = self._python_type_to_json(param_type)
            
            properties[param_name] = {"type": json_type}
            
            # 检查是否有默认值
            if param.default is inspect.Parameter.empty:
                required.append(param_name)
        
        return {
            "type": "object",
            "properties": properties,
            "required": required
        }
    
    def _python_type_to_json(self, py_type) -> str:
        """Python 类型转 JSON Schema 类型"""
        type_map = {
            str: "string",
            int: "integer",
            float: "number",
            bool: "boolean",
            list: "array",
            List: "array",
            dict: "object",
            Dict: "object",
        }
        
        # 处理泛型类型
        origin = getattr(py_type, '__origin__', None)
        if origin is list:
            return "array"
        if origin is dict:
            return "object"
        
        return type_map.get(py_type, "string")
    
    def get_tool(self, name: str) -> Optional[MCPTool]:
        """获取工具"""
        return self.tools.get(name)
    
    def list_tools(self) -> List[Dict[str, Any]]:
        """列出所有工具"""
        return [
            {
                "name": tool.name,
                "description": tool.description,
                "inputSchema": tool.input_schema
            }
            for tool in self.tools.values()
        ]

# ============================================================================
# JSON-RPC 消息处理
# ============================================================================

class JSONRPCError(Exception):
    """JSON-RPC 错误"""
    def __init__(self, code: int, message: str, data: Any = None):
        self.code = code
        self.message = message
        self.data = data
        super().__init__(message)


class MCPProtocolHandler:
    """MCP 协议处理器"""
    
    # MCP 协议版本
    PROTOCOL_VERSION = "2024-11-05"
    
    # 服务器信息
    SERVER_INFO = {
        "name": "rainy-mcp",
        "version": "1.0.0"
    }
    
    # 服务器能力
    CAPABILITIES = {
        "tools": {}
    }
    
    def __init__(self, tool_registry: ToolRegistry):
        self.tool_registry = tool_registry
    
    async def handle_message(self, session: MCPSession, message: Dict) -> Optional[Dict]:
        """处理 JSON-RPC 消息"""
        msg_id = message.get("id")
        method = message.get("method", "")
        params = message.get("params", {})
        
        try:
            # 根据方法分发处理
            if method == "initialize":
                result = await self._handle_initialize(session, params)
            elif method == "notifications/initialized":
                # 这是通知，不需要响应
                return None
            elif method == "tools/list":
                result = await self._handle_tools_list(session, params)
            elif method == "tools/call":
                result = await self._handle_tools_call(session, params)
            elif method == "ping":
                result = {}
            else:
                raise JSONRPCError(-32601, f"Method not found: {method}")
            
            # 构建成功响应
            if msg_id is not None:
                return {
                    "jsonrpc": "2.0",
                    "id": msg_id,
                    "result": result
                }
            return None
            
        except JSONRPCError as e:
            if msg_id is not None:
                return {
                    "jsonrpc": "2.0",
                    "id": msg_id,
                    "error": {
                        "code": e.code,
                        "message": e.message,
                        "data": e.data
                    }
                }
            return None
        except Exception as e:
            logger.error(f"处理消息时出错: {e}")
            if msg_id is not None:
                return {
                    "jsonrpc": "2.0",
                    "id": msg_id,
                    "error": {
                        "code": -32603,
                        "message": f"Internal error: {str(e)}"
                    }
                }
            return None
    
    async def _handle_initialize(self, session: MCPSession, params: Dict) -> Dict:
        """处理 initialize 请求"""
        session.client_info = params.get("clientInfo")
        session.initialized = True
        
        logger.info(f"会话初始化: {session.session_id}, 客户端: {session.client_info}")
        
        return {
            "protocolVersion": self.PROTOCOL_VERSION,
            "capabilities": self.CAPABILITIES,
            "serverInfo": self.SERVER_INFO
        }
    
    async def _handle_tools_list(self, session: MCPSession, params: Dict) -> Dict:
        """处理 tools/list 请求"""
        tools = self.tool_registry.list_tools()
        return {"tools": tools}
    
    async def _handle_tools_call(self, session: MCPSession, params: Dict) -> Dict:
        """处理 tools/call 请求"""
        tool_name = params.get("name")
        arguments = params.get("arguments", {})
        
        tool = self.tool_registry.get_tool(tool_name)
        if not tool:
            raise JSONRPCError(-32602, f"Unknown tool: {tool_name}")
        
        try:
            # 异步或同步执行工具
            if asyncio.iscoroutinefunction(tool.handler):
                result = await tool.handler(**arguments)
            else:
                # 在线程池中执行同步函数，避免阻塞
                loop = asyncio.get_event_loop()
                result = await loop.run_in_executor(None, lambda: tool.handler(**arguments))
            
            # 确保结果是字符串
            if not isinstance(result, str):
                result = json.dumps(result, ensure_ascii=False, indent=2)
            
            return {
                "content": [
                    {
                        "type": "text",
                        "text": result
                    }
                ]
            }
        except Exception as e:
            logger.error(f"执行工具 {tool_name} 时出错: {e}")
            return {
                "content": [
                    {
                        "type": "text",
                        "text": json.dumps({
                            "error": str(e),
                            "tool": tool_name
                        }, ensure_ascii=False)
                    }
                ],
                "isError": True
            }

# ============================================================================
# SSE MCP 服务器
# ============================================================================

class SSEMCPServer:
    """真正的 SSE MCP 服务器"""
    
    def __init__(self, host: str = "127.0.0.1", port: int = 3000):
        self.host = host
        self.port = port
        self.session_manager = SessionManager()
        self.tool_registry = ToolRegistry()
        self.protocol_handler = MCPProtocolHandler(self.tool_registry)
    
    def register_tool(self, name: str, description: str, handler: Callable,
                      input_schema: Optional[Dict] = None):
        """注册工具"""
        self.tool_registry.register(name, description, handler, input_schema)
    
    async def handle_sse(self, request: Request) -> StreamingResponse:
        """
        处理 SSE 连接请求 (GET /sse)
        
        建立 EventSource 长连接，用于服务器向客户端推送消息
        """
        # 创建新会话
        session = self.session_manager.create_session()
        
        async def event_generator():
            """SSE 事件生成器"""
            try:
                # 首先发送 endpoint 事件，告知客户端消息端点
                endpoint_url = f"/messages?session_id={session.session_id}"
                yield f"event: endpoint\ndata: {endpoint_url}\n\n"
                logger.info(f"SSE 连接建立，会话: {session.session_id}")
                
                # 心跳计数器
                heartbeat_interval = 15  # 15秒发送一次心跳（更频繁）
                last_heartbeat = time.time()
                
                while True:
                    try:
                        # 等待消息队列中的消息，带超时
                        try:
                            message = await asyncio.wait_for(
                                session.message_queue.get(),
                                timeout=0.5  # 更短的超时，更快响应
                            )
                            # 发送消息事件
                            data = json.dumps(message, ensure_ascii=False)
                            yield f"event: message\ndata: {data}\n\n"
                            logger.info(f"发送消息到客户端: {session.session_id}")
                            session.touch()
                        except asyncio.TimeoutError:
                            # 检查是否需要发送心跳
                            if time.time() - last_heartbeat > heartbeat_interval:
                                yield ": heartbeat\n\n"
                                last_heartbeat = time.time()
                        
                        # 检查客户端是否断开
                        if await request.is_disconnected():
                            logger.info(f"客户端断开连接，会话: {session.session_id}")
                            break
                            
                    except asyncio.CancelledError:
                        logger.info(f"SSE 连接取消，会话: {session.session_id}")
                        break
                    except Exception as e:
                        logger.error(f"SSE 循环错误: {e}")
                        break
                        
            except Exception as e:
                logger.error(f"SSE 事件生成器错误: {e}")
            finally:
                # 清理会话
                self.session_manager.remove_session(session.session_id)
                logger.info(f"SSE 连接关闭，会话已清理: {session.session_id}")
        
        return StreamingResponse(
            event_generator(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache, no-store, must-revalidate",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
                "Access-Control-Allow-Origin": "*",
            }
        )
    
    async def handle_messages(self, request: Request) -> JSONResponse:
        """
        处理客户端消息 (POST /messages)
        
        接收 JSON-RPC 消息，处理后通过 SSE 推送响应
        """
        # 获取 session_id
        session_id = request.query_params.get("session_id")
        if not session_id:
            logger.warning("请求缺少 session_id")
            return JSONResponse(
                {"error": "Missing session_id"},
                status_code=400
            )
        
        # 获取会话
        session = self.session_manager.get_session(session_id)
        if not session:
            logger.warning(f"无效或过期的会话: {session_id}")
            return JSONResponse(
                {"error": "Invalid or expired session"},
                status_code=404
            )
        
        try:
            # 解析请求体
            body = await request.json()
            method = body.get("method", "unknown")
            msg_id = body.get("id", "no-id")
            logger.info(f"收到消息: method={method}, id={msg_id}, session={session_id[:8]}...")
            
            # 处理消息
            response = await self.protocol_handler.handle_message(session, body)
            
            # 如果有响应，放入消息队列
            if response:
                await session.message_queue.put(response)
                logger.info(f"响应已入队: method={method}, id={msg_id}")
            
            # 返回 202 Accepted
            return JSONResponse({"status": "accepted"}, status_code=202)
            
        except json.JSONDecodeError as e:
            logger.error(f"JSON 解析错误: {e}")
            return JSONResponse(
                {"error": "Invalid JSON"},
                status_code=400
            )
        except Exception as e:
            logger.error(f"处理消息时出错: {e}", exc_info=True)
            return JSONResponse(
                {"error": str(e)},
                status_code=500
            )
    
    def create_app(self) -> Starlette:
        """创建 Starlette 应用"""
        
        async def homepage(request: Request) -> HTMLResponse:
            """状态页面"""
            html_content = """
            <!DOCTYPE html>
            <html>
            <head>
                <title>Rainy MCP 服务器</title>
                <style>
                    :root {
                        --primary-color: #1976d2;
                        --success-color: #2e7d32;
                        --background-color: #f5f5f5;
                        --card-background: white;
                        --text-color: #333;
                        --border-color: #ddd;
                    }
                    body { 
                        font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
                        margin: 0; padding: 0;
                        background: var(--background-color);
                        color: var(--text-color);
                        line-height: 1.6;
                    }
                    .container { 
                        max-width: 1000px; margin: 40px auto; padding: 30px;
                        background: var(--card-background);
                        border-radius: 12px;
                        box-shadow: 0 4px 6px rgba(0,0,0,0.1);
                    }
                    .header { margin-bottom: 30px; padding-bottom: 20px; border-bottom: 2px solid var(--border-color); }
                    .header h1 { color: var(--primary-color); margin: 0; font-size: 2.2em; }
                    .status {
                        padding: 20px; background: #e8f5e9; border-radius: 8px;
                        margin: 20px 0; color: var(--success-color);
                        display: flex; align-items: center; gap: 10px;
                    }
                    .status::before { content: "●"; color: var(--success-color); font-size: 1.5em; }
                    .endpoint-info {
                        background: #f8f9fa; padding: 20px; border-radius: 8px;
                        margin: 20px 0; border-left: 4px solid var(--primary-color);
                    }
                    .endpoint-info h3 { margin: 0 0 10px 0; color: var(--primary-color); }
                    .endpoint-info code { 
                        background: #e3f2fd; padding: 4px 8px; border-radius: 4px;
                        font-family: 'Consolas', monospace;
                    }
                    .tools-grid {
                        display: grid; grid-template-columns: repeat(auto-fill, minmax(300px, 1fr));
                        gap: 20px; margin: 30px 0;
                    }
                    .tool { 
                        padding: 20px; background: white;
                        border: 1px solid var(--border-color); border-radius: 8px;
                        transition: all 0.3s ease;
                    }
                    .tool:hover { transform: translateY(-2px); box-shadow: 0 4px 12px rgba(0,0,0,0.1); }
                    .tool h3 { margin: 0 0 10px 0; color: var(--primary-color); font-size: 1.2em; }
                    .tool p { margin: 0; color: #666; font-size: 0.95em; }
                </style>
            </head>
            <body>
                <div class="container">
                    <div class="header">
                        <h1>Rainy MCP 服务器</h1>
                        <p>真正的 SSE MCP 实现</p>
                    </div>
                    
                    <div class="status">服务器运行正常 (SSE Mode)</div>
                    
                    <div class="endpoint-info">
                        <h3>MCP 端点配置</h3>
                        <p><strong>SSE 端点:</strong> <code>GET /sse</code></p>
                        <p><strong>消息端点:</strong> <code>POST /messages?session_id=xxx</code></p>
                        <p><strong>Cursor 配置 URL:</strong> <code>http://127.0.0.1:3000/sse</code></p>
                    </div>
                    
                    <h2>基础工具 (8个)</h2>
                    <div class="tools-grid">
                        <div class="tool">
                            <h3>list_interfaces</h3>
                            <p>列出所有可用的网络接口</p>
                        </div>
                        <div class="tool">
                            <h3>capture_live</h3>
                            <p>实时抓包分析</p>
                        </div>
                        <div class="tool">
                            <h3>analyze_pcap</h3>
                            <p>分析 pcap 文件内容</p>
                        </div>
                        <div class="tool">
                            <h3>get_protocols</h3>
                            <p>获取支持的协议列表</p>
                        </div>
                        <div class="tool">
                            <h3>get_packet_statistics</h3>
                            <p>获取数据包统计信息</p>
                        </div>
                        <div class="tool">
                            <h3>extract_fields</h3>
                            <p>提取数据包中的特定字段</p>
                        </div>
                        <div class="tool">
                            <h3>analyze_protocols</h3>
                            <p>分析特定协议的数据包</p>
                        </div>
                        <div class="tool">
                            <h3>analyze_errors</h3>
                            <p>分析数据包中的错误</p>
                        </div>
                    </div>
                    
                    <h2 style="margin-top: 40px; color: #e91e63;">🎓 期末考试专用工具 (15个)</h2>
                    
                    <h3 style="color: #9c27b0; margin-top: 20px;">TLS/SSL 分析</h3>
                    <div class="tools-grid">
                        <div class="tool" style="border-left: 4px solid #e91e63;">
                            <h3>analyze_tls_handshake</h3>
                            <p>🔥 TLS握手分析 - 提取random随机数、cipher_suites</p>
                        </div>
                        <div class="tool" style="border-left: 4px solid #e91e63;">
                            <h3>extract_certificates</h3>
                            <p>🔥 提取签名证书和加密证书</p>
                        </div>
                        <div class="tool" style="border-left: 4px solid #e91e63;">
                            <h3>get_cipher_suites</h3>
                            <p>🔥 获取加密套件列表（找四个套件！）</p>
                        </div>
                    </div>
                    
                    <h3 style="color: #9c27b0; margin-top: 20px;">IPSec/ISAKMP 分析</h3>
                    <div class="tools-grid">
                        <div class="tool" style="border-left: 4px solid #ff5722;">
                            <h3>analyze_ipsec</h3>
                            <p>分析 ESP/AH 协议包</p>
                        </div>
                        <div class="tool" style="border-left: 4px solid #ff5722;">
                            <h3>analyze_isakmp</h3>
                            <p>🔥 IKE主模式分析 - 前四个包、证书、DH公钥</p>
                        </div>
                    </div>
                    
                    <h3 style="color: #9c27b0; margin-top: 20px;">数字证书解析</h3>
                    <div class="tools-grid">
                        <div class="tool" style="border-left: 4px solid #4caf50;">
                            <h3>parse_certificate</h3>
                            <p>🔥 证书深度解析 - 序列号、公钥、签名值、SM3摘要</p>
                        </div>
                        <div class="tool" style="border-left: 4px solid #4caf50;">
                            <h3>extract_public_key</h3>
                            <p>🔥 提取公钥 - RSA/SM2(512bit)/ECC</p>
                        </div>
                        <div class="tool" style="border-left: 4px solid #4caf50;">
                            <h3>get_signature_value</h3>
                            <p>🔥 获取签名值 - ServerKeyExchange签名、SM2签名</p>
                        </div>
                    </div>
                    
                    <h3 style="color: #9c27b0; margin-top: 20px;">流重组与协议分析</h3>
                    <div class="tools-grid">
                        <div class="tool">
                            <h3>follow_tcp_stream</h3>
                            <p>TCP 流追踪重组</p>
                        </div>
                        <div class="tool">
                            <h3>follow_udp_stream</h3>
                            <p>UDP 流追踪重组</p>
                        </div>
                        <div class="tool">
                            <h3>extract_http_objects</h3>
                            <p>HTTP 对象提取</p>
                        </div>
                        <div class="tool">
                            <h3>analyze_dns_detail</h3>
                            <p>DNS 深度分析</p>
                        </div>
                    </div>
                    
                    <h3 style="color: #9c27b0; margin-top: 20px;">安全检测与智能摘要</h3>
                    <div class="tools-grid">
                        <div class="tool">
                            <h3>detect_anomalies</h3>
                            <p>异常检测 - 端口扫描、可疑流量</p>
                        </div>
                        <div class="tool">
                            <h3>generate_traffic_summary</h3>
                            <p>智能流量摘要报告</p>
                        </div>
                        <div class="tool">
                            <h3>get_conversation_graph</h3>
                            <p>IP 通信图谱数据</p>
                        </div>
                    </div>
                    
                    <div style="margin-top: 40px; padding: 20px; background: #fff3e0; border-radius: 8px; border-left: 4px solid #ff9800;">
                        <h3 style="color: #e65100; margin: 0 0 10px 0;">📚 期末考试提示</h3>
                        <ul style="margin: 0; padding-left: 20px; color: #bf360c;">
                            <li>第八章 TLS: 用 <code>analyze_tls_handshake</code> 找 random 和 cipher_suite</li>
                            <li>第八章 ISAKMP: 用 <code>analyze_isakmp</code> 分析主模式前四个包</li>
                            <li>第九章 证书: 用 <code>parse_certificate</code> 提取公钥和签名值</li>
                            <li>第七章 SM2: 用 <code>get_signature_value</code> 找签名进行验签</li>
                        </ul>
                    </div>
                </div>
            </body>
            </html>
            """
            return HTMLResponse(html_content)
        
        # 配置中间件
        middleware = [
            Middleware(
                CORSMiddleware,
                allow_origins=["*"],
                allow_methods=["*"],
                allow_headers=["*"]
            )
        ]
        
        # 配置路由
        routes = [
            Route("/", homepage),
            Route("/status", homepage),
            Route("/sse", self.handle_sse, methods=["GET"]),
            Route("/messages", self.handle_messages, methods=["POST"]),
        ]
        
        async def on_startup():
            await self.session_manager.start_cleanup_task()
            logger.info("会话清理任务已启动")
        
        async def on_shutdown():
            await self.session_manager.stop_cleanup_task()
            logger.info("会话清理任务已停止")
        
        return Starlette(
            routes=routes,
            middleware=middleware,
            on_startup=[on_startup],
            on_shutdown=[on_shutdown]
        )
    
    def run(self):
        """运行服务器"""
        app = self.create_app()
        
        logger.info(f"服务器地址: http://{self.host}:{self.port}")
        logger.info(f"状态页面: http://{self.host}:{self.port}/status")
        logger.info(f"SSE 端点: http://{self.host}:{self.port}/sse")
        logger.info(f"消息端点: http://{self.host}:{self.port}/messages")
        
        config = uvicorn.Config(
            app,
            host=self.host,
            port=self.port,
            log_level="info"
        )
        server = uvicorn.Server(config)
        server.run()

# ============================================================================
# Wireshark 功能实现
# ============================================================================

class WiresharkMCP:
    """Wireshark/tshark 功能封装"""
    
    def __init__(self, tshark_path: str = "tshark"):
        self.tshark_path = tshark_path
        self._verify_tshark()
        self.running = True
        
    def _verify_tshark(self):
        """验证 tshark 是否可用"""
        try:
            subprocess.run([self.tshark_path, "-v"], 
                         capture_output=True, check=True)
        except subprocess.CalledProcessError as e:
            logger.error(f"tshark 验证失败: {e}")
            raise
        except FileNotFoundError:
            logger.error(f"找不到 tshark: {self.tshark_path}")
            raise

    def _format_json_output(self, json_str: str, max_packets: int = 5000) -> str:
        """格式化 JSON 输出"""
        try:
            # 兼容 None 输出
            if json_str is None:
                json_str = ""

            metadata = {
                "timestamp": datetime.now().isoformat(),
                "tshark_version": self._get_tshark_version(),
                "max_packets": max_packets
            }
            
            if not json_str.strip():
                return json.dumps({
                    "status": "no_data",
                    "metadata": metadata,
                    "message": "没有找到匹配的数据包",
                    "details": {
                        "possible_reasons": [
                            "过滤器可能过于严格",
                            "数据包中没有相关协议",
                            "文件可能为空"
                        ]
                    }
                }, ensure_ascii=False, indent=2)
                
            if json_str.startswith("[") or json_str.startswith("{"):
                data = json.loads(json_str)
                
                if isinstance(data, list):
                    packet_stats = {
                        "total_packets": len(data),
                        "returned_packets": min(len(data), max_packets),
                        "truncated": len(data) > max_packets
                    }
                    
                    if packet_stats["truncated"]:
                        data = data[:max_packets]
                        
                    return json.dumps({
                        "status": "success",
                        "metadata": metadata,
                        "statistics": packet_stats,
                        "data": data
                    }, ensure_ascii=False, indent=2)
                    
                return json.dumps({
                    "status": "success",
                    "metadata": metadata,
                    "data": data
                }, ensure_ascii=False, indent=2)
            
            return json.dumps({
                "status": "success",
                "metadata": metadata,
                "data": json_str.strip().split("\n")
            }, ensure_ascii=False, indent=2)
            
        except json.JSONDecodeError as e:
            return json.dumps({
                "status": "error",
                "metadata": metadata,
                "error": {
                    "type": "json_decode_error",
                    "message": str(e),
                    "raw_data": json_str[:200] + "..." if len(json_str) > 200 else json_str
                }
            }, ensure_ascii=False, indent=2)
            
    def _get_tshark_version(self) -> str:
        """获取 tshark 版本信息"""
        try:
            proc = subprocess.run([self.tshark_path, "-v"],
                                capture_output=True, text=True, check=True)
            version_line = proc.stdout.split("\n")[0]
            return version_line.strip()
        except Exception:
            return "unknown"

    def _run_tshark_command(self, cmd: List[str], max_packets: int = 5000) -> str:
        """运行 tshark 命令"""
        try:
            if "-c" in cmd:
                c_index = cmd.index("-c")
                if c_index + 1 < len(cmd):
                    packet_count = max(1, int(cmd[c_index + 1]))
                    cmd[c_index + 1] = str(packet_count)
            
            proc = subprocess.run(cmd, capture_output=True, text=True, check=True)
            return self._format_json_output(proc.stdout, max_packets)
        except subprocess.CalledProcessError as e:
            error_msg = f"tshark 命令执行失败: {e.stderr if e.stderr else str(e)}"
            logger.error(error_msg)
            return json.dumps({
                "error": error_msg,
                "command": " ".join(cmd),
                "建议": "请检查文件路径是否正确，以及是否有读取权限"
            }, ensure_ascii=False, indent=2)

    def _maybe_truncate(self, value: str, limit: int, full_output: bool = False) -> str:
        """在不需要完整输出时做可选截断"""
        if full_output or not isinstance(value, str):
            return value
        return value if len(value) <= limit else value[:limit] + "..."

    def capture_live(self, interface: str, duration: int = 10,
                    filter: str = "", max_packets: int = 100) -> str:
        """实时抓包"""
        cmd = [
            self.tshark_path,
            "-i", interface,
            "-a", f"duration:{duration}",
            "-T", "json",
            "-c", str(max_packets)
        ]
        if filter:
            cmd.extend(["-f", filter])
        return self._run_tshark_command(cmd, max_packets)

    def list_interfaces(self) -> str:
        """列出可用的网络接口"""
        cmd = [self.tshark_path, "-D"]
        try:
            proc = subprocess.run(cmd, capture_output=True, text=True, check=True)
            interfaces = []
            if proc.stdout:
                for line in proc.stdout.splitlines():
                    if line.strip():
                        try:
                            # 格式: "1. \Device\NPF_{...} (描述)"
                            parts = line.split(".", 1)
                            if len(parts) > 1:
                                rest = parts[1].strip()
                                if "[" in rest:
                                    name_part, desc_part = rest.split("[", 1)
                                    iface = name_part.strip()
                                    desc = desc_part.rstrip("]").strip()
                                elif "(" in rest:
                                    name_part, desc_part = rest.split("(", 1)
                                    iface = name_part.strip()
                                    desc = desc_part.rstrip(")").strip()
                                else:
                                    iface = rest.strip()
                                    desc = ""
                                interfaces.append({"name": iface, "description": desc})
                        except Exception as e:
                            logger.warning(f"解析接口行失败: {line}, 错误: {e}")
                            interfaces.append({"name": line.strip(), "description": ""})
            
            return json.dumps({
                "status": "success",
                "total": len(interfaces),
                "interfaces": interfaces
            }, ensure_ascii=False, indent=2)
        except subprocess.CalledProcessError as e:
            logger.error(f"获取接口列表失败: {e}")
            return json.dumps({
                "status": "error",
                "error": f"获取接口列表失败: {e.stderr if e.stderr else str(e)}"
            }, ensure_ascii=False, indent=2)

    def analyze_pcap(self, file_path: str, filter: str = "",
                    max_packets: int = 100) -> str:
        """分析 pcap 文件"""
        if not os.path.exists(file_path):
            raise FileNotFoundError(f"找不到文件: {file_path}")
            
        cmd = [
            self.tshark_path,
            "-r", file_path,
            "-T", "json",
            "-c", str(max_packets)
        ]
        if filter:
            cmd.extend(["-Y", filter])
        return self._run_tshark_command(cmd, max_packets)

    def get_protocols(self) -> str:
        """获取支持的协议列表"""
        cmd = [self.tshark_path, "-G", "protocols"]
        try:
            proc = subprocess.run(cmd, capture_output=True, text=True, check=True)
            if proc.stdout:
                protocols = []
                for line in proc.stdout.splitlines()[:100]:  # 限制前100个
                    if line.strip():
                        parts = line.split("\t")
                        if len(parts) >= 2:
                            protocols.append({
                                "name": parts[0],
                                "description": parts[2] if len(parts) > 2 else ""
                            })
                return json.dumps({
                    "status": "success",
                    "total": len(protocols),
                    "note": "仅显示前100个协议",
                    "protocols": protocols
                }, ensure_ascii=False, indent=2)
            return json.dumps({"status": "no_data", "protocols": []}, ensure_ascii=False)
        except subprocess.CalledProcessError as e:
            return json.dumps({
                "status": "error",
                "error": f"获取协议列表失败: {e.stderr if e.stderr else str(e)}"
            }, ensure_ascii=False, indent=2)

    def get_packet_statistics(self, file_path: str, filter: str = "") -> str:
        """获取数据包统计信息"""
        cmd = [
            self.tshark_path,
            "-r", file_path,
            "-q",
            "-z", "io,stat,1",
            "-z", "conv,ip",
            "-z", "endpoints,ip"
        ]
        if filter:
            cmd.extend(["-Y", filter])
        return self._run_tshark_command(cmd)

    def extract_fields(self, file_path: str, fields: List[str],
                      filter: str = "", max_packets: int = 5000) -> str:
        """提取特定字段信息"""
        if not os.path.exists(file_path):
            return json.dumps({
                "status": "error",
                "metadata": {"timestamp": datetime.now().isoformat(), "file_path": file_path},
                "error": {
                    "type": "file_not_found",
                    "message": f"找不到文件: {file_path}",
                    "details": {"suggestions": ["检查文件路径是否正确", "确认文件是否存在", "验证文件访问权限"]}
                }
            }, ensure_ascii=False, indent=2)
            
        cmd = [self.tshark_path, "-r", file_path, "-T", "fields"]
        for field in fields:
            cmd.extend(["-e", field])
        if filter:
            cmd.extend(["-Y", filter])
        if max_packets > 0:
            cmd.extend(["-c", str(max_packets)])
        
        result = self._run_tshark_command(cmd, max_packets)
        
        if isinstance(result, str) and not result.startswith("{"):
            lines = [line.strip() for line in result.splitlines() if line.strip()]
            if not lines:
                return json.dumps({
                    "status": "no_data",
                    "metadata": {"timestamp": datetime.now().isoformat(), "file_path": file_path, "fields": fields, "filter": filter},
                    "message": "没有找到匹配的数据包",
                    "details": {"fields_requested": fields, "filter_applied": filter or "无"}
                }, ensure_ascii=False, indent=2)
                
            counter = Counter(lines)
            total = len(lines)
            top10 = counter.most_common(10)
            
            stats = {
                "status": "success",
                "metadata": {"timestamp": datetime.now().isoformat(), "file_path": file_path, "fields": fields, "filter": filter},
                "statistics": {
                    "total_values": total,
                    "unique_values": len(counter),
                    "top_values": [
                        {"value": k, "count": v, "percentage": round(v/total*100, 2), "frequency": f"{v}/{total}"}
                        for k, v in top10
                    ]
                },
                "summary": {"most_common": top10[0][0] if top10 else None, "most_common_count": top10[0][1] if top10 else 0}
            }
            return json.dumps(stats, ensure_ascii=False, indent=2)
        return result

    def analyze_protocols(self, file_path: str, protocol: str = "",
                        max_packets: int = 100) -> str:
        """分析特定协议的数据包"""
        if not os.path.exists(file_path):
            return json.dumps({
                "error": f"找不到文件: {file_path}",
                "建议": "请检查文件路径是否正确"
            }, ensure_ascii=False, indent=2)
            
        cmd = [self.tshark_path, "-r", file_path, "-T", "json", "-c", str(max_packets)]
        if protocol:
            cmd.extend(["-Y", protocol.lower()])
            
        result = self._run_tshark_command(cmd, max_packets)
        
        try:
            data = json.loads(result)
            if isinstance(data, list):
                stats = {"协议": protocol if protocol else "all", "总数据包数": len(data), "数据包详情": data}
                return json.dumps(stats, ensure_ascii=False, indent=2)
        except json.JSONDecodeError:
            pass
        return result

    def analyze_errors(self, file_path: str, error_type: str = "all",
                      max_packets: int = 5000) -> str:
        """分析数据包中的错误"""
        if not os.path.exists(file_path):
            return json.dumps({
                "error": f"找不到文件: {file_path}",
                "建议": "请检查文件路径是否正确"
            }, ensure_ascii=False, indent=2)
        
        filters = {
            "all": "(_ws.malformed) or (tcp.analysis.flags) or (tcp.analysis.retransmission) or (tcp.analysis.duplicate_ack) or (tcp.analysis.lost_segment)",
            "malformed": "_ws.malformed",
            "tcp": "tcp.analysis.flags",
            "retransmission": "tcp.analysis.retransmission",
            "duplicate_ack": "tcp.analysis.duplicate_ack",
            "lost_segment": "tcp.analysis.lost_segment"
        }
        
        filter_expr = filters.get(error_type, filters["all"])
        cmd = [self.tshark_path, "-r", file_path, "-Y", filter_expr, "-T", "json", "-c", str(max_packets)]
        
        result = self._run_tshark_command(cmd, max_packets)
        
        try:
            data = json.loads(result)
            if isinstance(data, list):
                stats = {"总错误包数": len(data), "错误类型": error_type, "过滤器表达式": filter_expr, "数据包详情": data}
                return json.dumps(stats, ensure_ascii=False, indent=2)
        except json.JSONDecodeError:
            pass
        return result

    def stop(self):
        """停止服务"""
        self.running = False

    # ========================================================================
    # TLS/SSL 深度分析工具
    # ========================================================================

    def analyze_tls_handshake(self, file_path: str, stream_index: int = -1,
                              max_packets: int = 100, full_output: bool = False) -> str:
        """
        分析 TLS 握手过程，提取关键信息
        包括：random、cipher_suites、证书、签名等
        """
        if not os.path.exists(file_path):
            return json.dumps({
                "status": "error",
                "error": f"找不到文件: {file_path}"
            }, ensure_ascii=False, indent=2)
        
        # 提取 TLS 握手相关字段
        fields = [
            "frame.number",
            "frame.time_relative",
            "ip.src",
            "ip.dst",
            "tcp.srcport",
            "tcp.dstport",
            "tls.record.content_type",
            "tls.handshake.type",
            "tls.handshake.version",
            "tls.handshake.random",
            "tls.handshake.session_id",
            "tls.handshake.cipher_suites",
            "tls.handshake.ciphersuite",
            "tls.handshake.extensions_server_name",
            "tls.handshake.certificate",
            "tls.handshake.sig_hash_alg",
            "tls.handshake.sig_len",
            "tls.handshake.sig",
            # 国密相关
            "tls.handshake.certificate_type",
        ]
        
        filter_expr = "tls.handshake"
        if stream_index >= 0:
            filter_expr = f"tls.handshake and tcp.stream eq {stream_index}"
        
        cmd = [self.tshark_path, "-r", file_path, "-Y", filter_expr, "-T", "fields"]
        for f in fields:
            cmd.extend(["-e", f])
        cmd.extend(["-E", "separator=|", "-c", str(max_packets)])
        
        try:
            proc = subprocess.run(cmd, capture_output=True, text=True, check=True)
            lines = proc.stdout.strip().split("\n") if proc.stdout.strip() else []
            
            handshakes = []
            handshake_types = {
                "0": "HelloRequest",
                "1": "ClientHello",
                "2": "ServerHello",
                "4": "NewSessionTicket",
                "11": "Certificate",
                "12": "ServerKeyExchange",
                "13": "CertificateRequest",
                "14": "ServerHelloDone",
                "15": "CertificateVerify",
                "16": "ClientKeyExchange",
                "20": "Finished"
            }
            
            for line in lines:
                if not line.strip():
                    continue
                parts = line.split("|")
                if len(parts) >= 10:
                    hs_type = parts[7] if len(parts) > 7 else ""
                    hs_type_name = handshake_types.get(hs_type, f"Unknown({hs_type})")
                    
                    handshake = {
                        "frame_number": parts[0],
                        "time_relative": parts[1],
                        "src_ip": parts[2],
                        "dst_ip": parts[3],
                        "src_port": parts[4],
                        "dst_port": parts[5],
                        "content_type": parts[6],
                        "handshake_type": hs_type_name,
                        "version": parts[8] if len(parts) > 8 else "",
                        "random": parts[9] if len(parts) > 9 else "",
                        "session_id": parts[10] if len(parts) > 10 else "",
                        "cipher_suites": parts[11] if len(parts) > 11 else "",
                        "selected_cipher": parts[12] if len(parts) > 12 else "",
                        "server_name": parts[13] if len(parts) > 13 else "",
                        "certificate": self._maybe_truncate(parts[14] if len(parts) > 14 else "", 800, full_output),
                        "signature_algorithm": parts[15] if len(parts) > 15 else "",
                        "signature_length": parts[16] if len(parts) > 16 else "",
                        "signature": self._maybe_truncate(parts[17] if len(parts) > 17 else "", 800, full_output),
                    }
                    handshakes.append(handshake)
            
            return json.dumps({
                "status": "success",
                "metadata": {
                    "file": file_path,
                    "timestamp": datetime.now().isoformat(),
                    "filter": filter_expr,
                    "full_output": full_output
                },
                "total_handshake_messages": len(handshakes),
                "handshakes": handshakes,
                "tips": {
                    "random": "32字节随机数，用于密钥派生",
                    "cipher_suites": "客户端支持的加密套件列表",
                    "selected_cipher": "服务器选择的加密套件"
                }
            }, ensure_ascii=False, indent=2)
            
        except subprocess.CalledProcessError as e:
            return json.dumps({
                "status": "error",
                "error": str(e.stderr if e.stderr else e)
            }, ensure_ascii=False, indent=2)

    def extract_certificates(self, file_path: str, output_dir: str = "",
                             max_packets: int = 100, full_output: bool = False) -> str:
        """
        从 TLS 流量中提取证书信息
        包括签名证书和加密证书
        """
        if not os.path.exists(file_path):
            return json.dumps({
                "status": "error",
                "error": f"找不到文件: {file_path}"
            }, ensure_ascii=False, indent=2)
        
        # 提取证书相关字段
        fields = [
            "frame.number",
            "ip.src",
            "ip.dst",
            "tls.handshake.certificate",
            "x509sat.utf8String",
            "x509ce.dNSName",
            "x509af.serialNumber",
            "x509af.utcTime",
            "x509af.algorithmId",
            "x509af.subjectPublicKeyInfo",
            "x509af.signatureValue",
        ]
        
        cmd = [self.tshark_path, "-r", file_path, "-Y", "tls.handshake.type == 11", 
               "-T", "fields"]
        for f in fields:
            cmd.extend(["-e", f])
        cmd.extend(["-E", "separator=|", "-c", str(max_packets)])
        
        try:
            proc = subprocess.run(cmd, capture_output=True, text=True, check=True)
            lines = proc.stdout.strip().split("\n") if proc.stdout.strip() else []
            
            certificates = []
            for idx, line in enumerate(lines):
                if not line.strip():
                    continue
                parts = line.split("|")
                cert = {
                    "index": idx + 1,
                    "frame_number": parts[0] if len(parts) > 0 else "",
                    "src_ip": parts[1] if len(parts) > 1 else "",
                    "dst_ip": parts[2] if len(parts) > 2 else "",
                    "certificate_hex": self._maybe_truncate(parts[3] if len(parts) > 3 else "", 2000, full_output),
                    "common_name": parts[4] if len(parts) > 4 else "",
                    "dns_name": parts[5] if len(parts) > 5 else "",
                    "serial_number": parts[6] if len(parts) > 6 else "",
                    "validity": parts[7] if len(parts) > 7 else "",
                    "algorithm": parts[8] if len(parts) > 8 else "",
                    "public_key_info": self._maybe_truncate(parts[9] if len(parts) > 9 else "", 2000, full_output),
                    "signature_value": self._maybe_truncate(parts[10] if len(parts) > 10 else "", 2000, full_output),
                }
                certificates.append(cert)
            
            return json.dumps({
                "status": "success",
                "metadata": {
                    "file": file_path,
                    "timestamp": datetime.now().isoformat(),
                    "full_output": full_output
                },
                "total_certificates": len(certificates),
                "certificates": certificates,
                "tips": {
                    "签名证书": "用于数字签名验证身份",
                    "加密证书": "用于密钥交换加密",
                    "serial_number": "证书序列号，唯一标识",
                    "signature_value": "CA对证书的签名值"
                }
            }, ensure_ascii=False, indent=2)
            
        except subprocess.CalledProcessError as e:
            return json.dumps({
                "status": "error",
                "error": str(e.stderr if e.stderr else e)
            }, ensure_ascii=False, indent=2)

    def get_cipher_suites(self, file_path: str, max_packets: int = 50) -> str:
        """
        提取 TLS ClientHello 中的加密套件列表
        这是期末考试的重点！
        """
        if not os.path.exists(file_path):
            return json.dumps({
                "status": "error",
                "error": f"找不到文件: {file_path}"
            }, ensure_ascii=False, indent=2)
        
        # 提取 ClientHello 的 cipher_suites
        fields = [
            "frame.number",
            "ip.src",
            "ip.dst",
            "tls.handshake.version",
            "tls.handshake.cipher_suites",
            "tls.handshake.ciphersuite",
            "tls.handshake.extensions_supported_group",
            "tls.handshake.sig_hash_alg",
        ]
        
        cmd = [self.tshark_path, "-r", file_path, "-Y", 
               "tls.handshake.type == 1 or tls.handshake.type == 2",
               "-T", "fields"]
        for f in fields:
            cmd.extend(["-e", f])
        cmd.extend(["-E", "separator=|", "-c", str(max_packets)])
        
        try:
            proc = subprocess.run(cmd, capture_output=True, text=True, check=True)
            lines = proc.stdout.strip().split("\n") if proc.stdout.strip() else []
            
            # 常见加密套件映射
            cipher_suite_names = {
                "0x1301": "TLS_AES_128_GCM_SHA256",
                "0x1302": "TLS_AES_256_GCM_SHA384",
                "0x1303": "TLS_CHACHA20_POLY1305_SHA256",
                "0xc02c": "TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384",
                "0xc02b": "TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256",
                "0xc030": "TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384",
                "0xc02f": "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256",
                "0x009f": "TLS_DHE_RSA_WITH_AES_256_GCM_SHA384",
                "0x009e": "TLS_DHE_RSA_WITH_AES_128_GCM_SHA256",
                "0x00e013": "TLS_SM4_GCM_SM3 (国密)",
                "0x00e011": "TLS_ECDHE_SM4_CBC_SM3 (国密)",
            }
            
            results = []
            for line in lines:
                if not line.strip():
                    continue
                parts = line.split("|")
                
                # 解析 cipher_suites 列表
                cipher_suites_raw = parts[4] if len(parts) > 4 else ""
                cipher_list = cipher_suites_raw.split(",") if cipher_suites_raw else []
                
                parsed_ciphers = []
                for cs in cipher_list[:20]:  # 限制显示前20个
                    cs = cs.strip()
                    name = cipher_suite_names.get(cs, f"Unknown({cs})")
                    parsed_ciphers.append({"code": cs, "name": name})
                
                result = {
                    "frame_number": parts[0] if len(parts) > 0 else "",
                    "src_ip": parts[1] if len(parts) > 1 else "",
                    "dst_ip": parts[2] if len(parts) > 2 else "",
                    "tls_version": parts[3] if len(parts) > 3 else "",
                    "cipher_suites_count": len(cipher_list),
                    "cipher_suites": parsed_ciphers,
                    "selected_cipher": parts[5] if len(parts) > 5 else "",
                    "supported_groups": parts[6] if len(parts) > 6 else "",
                    "signature_algorithms": parts[7] if len(parts) > 7 else "",
                }
                results.append(result)
            
            return json.dumps({
                "status": "success",
                "metadata": {
                    "file": file_path,
                    "timestamp": datetime.now().isoformat()
                },
                "total_hello_messages": len(results),
                "results": results,
                "tips": {
                    "ClientHello": "客户端发送，包含支持的所有加密套件",
                    "ServerHello": "服务器响应，包含选中的加密套件",
                    "考试提示": "注意第二个包（ServerHello）中的 selected_cipher 字段"
                }
            }, ensure_ascii=False, indent=2)
            
        except subprocess.CalledProcessError as e:
            return json.dumps({
                "status": "error",
                "error": str(e.stderr if e.stderr else e)
            }, ensure_ascii=False, indent=2)

    # ========================================================================
    # IPSec/ISAKMP 分析工具
    # ========================================================================

    def analyze_ipsec(self, file_path: str, max_packets: int = 100) -> str:
        """
        分析 IPSec ESP/AH 协议包
        """
        if not os.path.exists(file_path):
            return json.dumps({
                "status": "error",
                "error": f"找不到文件: {file_path}"
            }, ensure_ascii=False, indent=2)
        
        fields = [
            "frame.number",
            "frame.time_relative",
            "ip.src",
            "ip.dst",
            "esp.spi",
            "esp.sequence",
            "ah.spi",
            "ah.sequence",
            "ah.icv",
        ]
        
        cmd = [self.tshark_path, "-r", file_path, "-Y", "esp or ah", "-T", "fields"]
        for f in fields:
            cmd.extend(["-e", f])
        cmd.extend(["-E", "separator=|", "-c", str(max_packets)])
        
        try:
            proc = subprocess.run(cmd, capture_output=True, text=True, check=True)
            lines = proc.stdout.strip().split("\n") if proc.stdout.strip() else []
            
            packets = []
            for line in lines:
                if not line.strip():
                    continue
                parts = line.split("|")
                packet = {
                    "frame_number": parts[0] if len(parts) > 0 else "",
                    "time_relative": parts[1] if len(parts) > 1 else "",
                    "src_ip": parts[2] if len(parts) > 2 else "",
                    "dst_ip": parts[3] if len(parts) > 3 else "",
                    "esp_spi": parts[4] if len(parts) > 4 else "",
                    "esp_sequence": parts[5] if len(parts) > 5 else "",
                    "ah_spi": parts[6] if len(parts) > 6 else "",
                    "ah_sequence": parts[7] if len(parts) > 7 else "",
                    "ah_icv": parts[8] if len(parts) > 8 else "",
                }
                packets.append(packet)
            
            return json.dumps({
                "status": "success",
                "metadata": {
                    "file": file_path,
                    "timestamp": datetime.now().isoformat()
                },
                "total_packets": len(packets),
                "packets": packets,
                "tips": {
                    "ESP": "封装安全载荷，提供加密和认证",
                    "AH": "认证头，仅提供认证",
                    "SPI": "安全参数索引，标识SA"
                }
            }, ensure_ascii=False, indent=2)
            
        except subprocess.CalledProcessError as e:
            return json.dumps({
                "status": "error",
                "error": str(e.stderr if e.stderr else e)
            }, ensure_ascii=False, indent=2)

    def analyze_isakmp(self, file_path: str, max_packets: int = 100) -> str:
        """
        分析 IKE/ISAKMP 密钥交换协议
        期末考试重点：主模式的前四个包分析
        """
        if not os.path.exists(file_path):
            return json.dumps({
                "status": "error",
                "error": f"找不到文件: {file_path}"
            }, ensure_ascii=False, indent=2)
        
        fields = [
            "frame.number",
            "frame.time_relative",
            "ip.src",
            "ip.dst",
            "isakmp.exchangetype",
            "isakmp.flags",
            "isakmp.messageid",
            "isakmp.nextpayload",
            "isakmp.initcookie",
            "isakmp.respcookie",
            "isakmp.sa.situation",
            "isakmp.prop.protoid",
            "isakmp.prop.transforms",
            "isakmp.tf.id",
            "isakmp.key_exchange.dh_group",
            "isakmp.key_exchange.data",
            "isakmp.nonce",
            "isakmp.id.type",
            "isakmp.id.data",
            "isakmp.cert.type",
            "isakmp.cert.data",
            "isakmp.sig",
        ]
        
        cmd = [self.tshark_path, "-r", file_path, "-Y", "isakmp", "-T", "fields"]
        for f in fields:
            cmd.extend(["-e", f])
        cmd.extend(["-E", "separator=|", "-c", str(max_packets)])
        
        try:
            proc = subprocess.run(cmd, capture_output=True, text=True, check=True)
            lines = proc.stdout.strip().split("\n") if proc.stdout.strip() else []
            
            exchange_types = {
                "0": "None",
                "1": "Base",
                "2": "Identity Protection (Main Mode)",
                "3": "Authentication Only",
                "4": "Aggressive",
                "5": "Informational",
                "32": "Quick Mode",
                "33": "New Group Mode",
            }
            
            packets = []
            for idx, line in enumerate(lines):
                if not line.strip():
                    continue
                parts = line.split("|")
                
                exch_type = parts[4] if len(parts) > 4 else ""
                exch_name = exchange_types.get(exch_type, f"Unknown({exch_type})")
                
                packet = {
                    "packet_index": idx + 1,
                    "frame_number": parts[0] if len(parts) > 0 else "",
                    "time_relative": parts[1] if len(parts) > 1 else "",
                    "src_ip": parts[2] if len(parts) > 2 else "",
                    "dst_ip": parts[3] if len(parts) > 3 else "",
                    "exchange_type": exch_name,
                    "flags": parts[5] if len(parts) > 5 else "",
                    "message_id": parts[6] if len(parts) > 6 else "",
                    "next_payload": parts[7] if len(parts) > 7 else "",
                    "initiator_cookie": parts[8] if len(parts) > 8 else "",
                    "responder_cookie": parts[9] if len(parts) > 9 else "",
                    "sa_situation": parts[10] if len(parts) > 10 else "",
                    "protocol_id": parts[11] if len(parts) > 11 else "",
                    "transforms": parts[12] if len(parts) > 12 else "",
                    "transform_id": parts[13] if len(parts) > 13 else "",
                    "dh_group": parts[14] if len(parts) > 14 else "",
                    "key_exchange_data": parts[15][:200] + "..." if len(parts) > 15 and len(parts[15]) > 200 else (parts[15] if len(parts) > 15 else ""),
                    "nonce": parts[16][:100] + "..." if len(parts) > 16 and len(parts[16]) > 100 else (parts[16] if len(parts) > 16 else ""),
                    "id_type": parts[17] if len(parts) > 17 else "",
                    "id_data": parts[18] if len(parts) > 18 else "",
                    "cert_type": parts[19] if len(parts) > 19 else "",
                    "cert_data": parts[20][:200] + "..." if len(parts) > 20 and len(parts[20]) > 200 else (parts[20] if len(parts) > 20 else ""),
                    "signature": parts[21][:200] + "..." if len(parts) > 21 and len(parts[21]) > 200 else (parts[21] if len(parts) > 21 else ""),
                }
                packets.append(packet)
            
            # 分析主模式各阶段
            main_mode_analysis = {
                "第1-2包": "SA协商 - 协商加密算法、认证方法等",
                "第3-4包": "密钥交换 - 交换DH公钥(key_exchange_data)和Nonce",
                "第5-6包": "身份验证 - 交换身份信息和证书"
            }
            
            return json.dumps({
                "status": "success",
                "metadata": {
                    "file": file_path,
                    "timestamp": datetime.now().isoformat()
                },
                "total_packets": len(packets),
                "packets": packets,
                "main_mode_explanation": main_mode_analysis,
                "tips": {
                    "考试重点": "主模式前四个包的分析",
                    "第1个包": "发起方发送SA提议",
                    "第2个包": "响应方选择SA参数",
                    "第3个包": "发起方发送DH公钥和Nonce",
                    "第4个包": "响应方发送DH公钥和Nonce",
                    "证书": "第5-6包中包含签名证书和加密证书",
                    "key_exchange_data": "DH公钥值（private是临时密钥）"
                }
            }, ensure_ascii=False, indent=2)
            
        except subprocess.CalledProcessError as e:
            return json.dumps({
                "status": "error",
                "error": str(e.stderr if e.stderr else e)
            }, ensure_ascii=False, indent=2)

    # ========================================================================
    # 数字证书深度解析工具
    # ========================================================================

    def parse_certificate(self, file_path: str, cert_index: int = 0,
                          max_packets: int = 50, full_output: bool = False) -> str:
        """
        深度解析 X.509 数字证书
        提取序列号、公钥、签名值、摘要值等
        """
        if not os.path.exists(file_path):
            return json.dumps({
                "status": "error",
                "error": f"找不到文件: {file_path}"
            }, ensure_ascii=False, indent=2)
        
        fields = [
            "frame.number",
            "x509af.serialNumber",
            "x509af.issuer",
            "x509af.subject",
            "x509af.notBefore",
            "x509af.notAfter",
            "x509af.algorithmId",
            "x509af.subjectPublicKeyInfo",
            "x509af.signatureValue",
            "x509sat.utf8String",
            "x509sat.printableString",
            "x509ce.dNSName",
            "x509if.rdnSequence",
            "pkcs-1.modulus",
            "pkcs-1.publicExponent",
            "x509af.algorithm.id",
        ]
        
        cmd = [self.tshark_path, "-r", file_path, "-Y", 
               "tls.handshake.type == 11 or isakmp.cert",
               "-T", "fields"]
        for f in fields:
            cmd.extend(["-e", f])
        cmd.extend(["-E", "separator=|", "-c", str(max_packets)])
        
        try:
            proc = subprocess.run(cmd, capture_output=True, text=True, check=True)
            lines = proc.stdout.strip().split("\n") if proc.stdout.strip() else []
            
            certs = []
            for idx, line in enumerate(lines):
                if not line.strip():
                    continue
                parts = line.split("|")
                
                cert = {
                    "index": idx + 1,
                    "frame_number": parts[0] if len(parts) > 0 else "",
                    "serial_number": parts[1] if len(parts) > 1 else "",
                    "issuer": parts[2] if len(parts) > 2 else "",
                    "subject": parts[3] if len(parts) > 3 else "",
                    "not_before": parts[4] if len(parts) > 4 else "",
                    "not_after": parts[5] if len(parts) > 5 else "",
                    "algorithm_id": parts[6] if len(parts) > 6 else "",
                    "public_key_info": self._maybe_truncate(parts[7] if len(parts) > 7 else "", 3000, full_output),
                    "signature_value": self._maybe_truncate(parts[8] if len(parts) > 8 else "", 3000, full_output),
                    "common_name": parts[9] if len(parts) > 9 else "",
                    "printable_string": parts[10] if len(parts) > 10 else "",
                    "dns_name": parts[11] if len(parts) > 11 else "",
                    "rdn_sequence": self._maybe_truncate(parts[12] if len(parts) > 12 else "", 2000, full_output),
                    "rsa_modulus": self._maybe_truncate(parts[13] if len(parts) > 13 else "", 2000, full_output),
                    "rsa_exponent": parts[14] if len(parts) > 14 else "",
                    "signature_algorithm": parts[15] if len(parts) > 15 else "",
                }
                certs.append(cert)
            
            return json.dumps({
                "status": "success",
                "metadata": {
                    "file": file_path,
                    "timestamp": datetime.now().isoformat(),
                    "full_output": full_output
                },
                "total_certificates": len(certs),
                "certificates": certs,
                "tips": {
                    "serial_number": "证书序列号，用于唯一标识证书",
                    "signature_value": "CA对证书的签名，用于验证证书真伪",
                    "public_key_info": "包含公钥算法和公钥值",
                    "algorithm_id": "签名算法（如SM2/RSA）",
                    "SM3摘要": "对证书tbsCertificate部分做SM3哈希",
                    "考试提示": "根据序列号找对应的公钥"
                }
            }, ensure_ascii=False, indent=2)
            
        except subprocess.CalledProcessError as e:
            return json.dumps({
                "status": "error",
                "error": str(e.stderr if e.stderr else e)
            }, ensure_ascii=False, indent=2)

    def extract_public_key(self, file_path: str, max_packets: int = 50, full_output: bool = False) -> str:
        """
        从证书或流量中提取公钥
        支持 RSA、SM2、ECC 公钥
        """
        if not os.path.exists(file_path):
            return json.dumps({
                "status": "error",
                "error": f"找不到文件: {file_path}"
            }, ensure_ascii=False, indent=2)
        
        fields = [
            "frame.number",
            "ip.src",
            "ip.dst",
            "x509af.algorithm.id",
            "x509af.subjectPublicKeyInfo",
            "pkcs-1.modulus",
            "pkcs-1.publicExponent",
            "x509sat.utf8String",
            "tls.handshake.server_point",
            "isakmp.key_exchange.data",
        ]
        
        cmd = [self.tshark_path, "-r", file_path, "-Y", 
               "tls.handshake.type == 11 or tls.handshake.type == 12 or isakmp.key_exchange",
               "-T", "fields"]
        for f in fields:
            cmd.extend(["-e", f])
        cmd.extend(["-E", "separator=|", "-c", str(max_packets)])
        
        try:
            proc = subprocess.run(cmd, capture_output=True, text=True, check=True)
            lines = proc.stdout.strip().split("\n") if proc.stdout.strip() else []
            
            keys = []
            for idx, line in enumerate(lines):
                if not line.strip():
                    continue
                parts = line.split("|")
                
                algorithm = parts[3] if len(parts) > 3 else ""
                key_type = "Unknown"
                if "1.2.840.113549.1.1" in algorithm:
                    key_type = "RSA"
                elif "1.2.156.10197" in algorithm:
                    key_type = "SM2 (国密)"
                elif "1.2.840.10045" in algorithm:
                    key_type = "ECDSA/ECC"
                
                key = {
                    "index": idx + 1,
                    "frame_number": parts[0] if len(parts) > 0 else "",
                    "src_ip": parts[1] if len(parts) > 1 else "",
                    "dst_ip": parts[2] if len(parts) > 2 else "",
                    "algorithm_oid": algorithm,
                    "key_type": key_type,
                    "public_key_info": self._maybe_truncate(parts[4] if len(parts) > 4 else "", 3000, full_output),
                    "rsa_modulus_n": self._maybe_truncate(parts[5] if len(parts) > 5 else "", 2000, full_output),
                    "rsa_exponent_e": parts[6] if len(parts) > 6 else "",
                    "common_name": parts[7] if len(parts) > 7 else "",
                    "ecdh_server_point": self._maybe_truncate(parts[8] if len(parts) > 8 else "", 2000, full_output),
                    "ike_key_exchange": self._maybe_truncate(parts[9] if len(parts) > 9 else "", 2000, full_output),
                }
                keys.append(key)
            
            return json.dumps({
                "status": "success",
                "metadata": {
                    "file": file_path,
                    "timestamp": datetime.now().isoformat(),
                    "full_output": full_output
                },
                "total_keys": len(keys),
                "public_keys": keys,
                "tips": {
                    "RSA公钥": "由模数n和指数e组成",
                    "SM2公钥": "512bit = 64字节，前32字节为x，后32字节为y",
                    "ECC公钥": "椭圆曲线上的点坐标",
                    "考试提示": "SM2私钥256bit，公钥512bit"
                }
            }, ensure_ascii=False, indent=2)
            
        except subprocess.CalledProcessError as e:
            return json.dumps({
                "status": "error",
                "error": str(e.stderr if e.stderr else e)
            }, ensure_ascii=False, indent=2)

    def get_signature_value(self, file_path: str, max_packets: int = 50, full_output: bool = False) -> str:
        """
        提取数字签名相关信息
        包括证书签名、ServerKeyExchange签名等
        """
        if not os.path.exists(file_path):
            return json.dumps({
                "status": "error",
                "error": f"找不到文件: {file_path}"
            }, ensure_ascii=False, indent=2)
        
        fields = [
            "frame.number",
            "ip.src",
            "ip.dst",
            "tls.handshake.type",
            "tls.handshake.sig_hash_alg",
            "tls.handshake.sig_len",
            "tls.handshake.sig",
            "x509af.signatureValue",
            "x509af.algorithmId",
            "isakmp.sig",
        ]
        
        cmd = [self.tshark_path, "-r", file_path, "-Y", 
               "tls.handshake.type == 11 or tls.handshake.type == 12 or tls.handshake.type == 15 or isakmp.sig",
               "-T", "fields"]
        for f in fields:
            cmd.extend(["-e", f])
        cmd.extend(["-E", "separator=|", "-c", str(max_packets)])
        
        try:
            proc = subprocess.run(cmd, capture_output=True, text=True, check=True)
            lines = proc.stdout.strip().split("\n") if proc.stdout.strip() else []
            
            handshake_types = {
                "11": "Certificate",
                "12": "ServerKeyExchange",
                "15": "CertificateVerify",
            }
            
            signatures = []
            for idx, line in enumerate(lines):
                if not line.strip():
                    continue
                parts = line.split("|")
                
                hs_type = parts[3] if len(parts) > 3 else ""
                hs_name = handshake_types.get(hs_type, f"Unknown({hs_type})")
                
                sig = {
                    "index": idx + 1,
                    "frame_number": parts[0] if len(parts) > 0 else "",
                    "src_ip": parts[1] if len(parts) > 1 else "",
                    "dst_ip": parts[2] if len(parts) > 2 else "",
                    "message_type": hs_name,
                    "signature_hash_algorithm": parts[4] if len(parts) > 4 else "",
                    "signature_length": parts[5] if len(parts) > 5 else "",
                    "tls_signature": self._maybe_truncate(parts[6] if len(parts) > 6 else "", 4000, full_output),
                    "certificate_signature": self._maybe_truncate(parts[7] if len(parts) > 7 else "", 4000, full_output),
                    "signature_algorithm": parts[8] if len(parts) > 8 else "",
                    "isakmp_signature": self._maybe_truncate(parts[9] if len(parts) > 9 else "", 4000, full_output),
                }
                signatures.append(sig)
            
            return json.dumps({
                "status": "success",
                "metadata": {
                    "file": file_path,
                    "timestamp": datetime.now().isoformat(),
                    "full_output": full_output
                },
                "total_signatures": len(signatures),
                "signatures": signatures,
                "tips": {
                    "Certificate(11)": "证书消息，包含CA对证书的签名",
                    "ServerKeyExchange(12)": "密钥交换消息，包含服务器的签名",
                    "CertificateVerify(15)": "证书验证消息，客户端签名",
                    "SM2签名": "由r和s两部分组成，各32字节",
                    "考试提示": "找到签名值和公钥后可进行验签"
                }
            }, ensure_ascii=False, indent=2)
            
        except subprocess.CalledProcessError as e:
            return json.dumps({
                "status": "error",
                "error": str(e.stderr if e.stderr else e)
            }, ensure_ascii=False, indent=2)

    # ========================================================================
    # TCP/UDP 流重组工具
    # ========================================================================

    def follow_tcp_stream(self, file_path: str, stream_index: int = 0,
                          output_format: str = "ascii", max_lines: int = 2000) -> str:
        """
        追踪并重组 TCP 流
        支持 ascii、hex、raw 格式
        """
        if not os.path.exists(file_path):
            return json.dumps({
                "status": "error",
                "error": f"找不到文件: {file_path}"
            }, ensure_ascii=False, indent=2)
        
        valid_formats = ["ascii", "hex", "raw"]
        if output_format not in valid_formats:
            output_format = "ascii"
        
        cmd = [self.tshark_path, "-r", file_path, "-q",
               "-z", f"follow,tcp,{output_format},{stream_index}"]
        
        try:
            proc = subprocess.run(cmd, capture_output=True, text=True, check=True)
            output = proc.stdout
            
            # 解析输出获取流信息
            lines = output.split("\n")
            stream_info = {}
            content_lines = []
            in_content = False
            
            for line in lines:
                if "====" in line and "Follow" in line:
                    # 解析流信息头
                    continue
                elif "Node 0:" in line or "Node 1:" in line:
                    continue
                elif line.strip():
                    content_lines.append(line)
            
            truncated = False
            if max_lines > 0 and len(content_lines) > max_lines:
                truncated = True
                content_lines = content_lines[:max_lines]

            return json.dumps({
                "status": "success",
                "metadata": {
                    "file": file_path,
                    "stream_index": stream_index,
                    "format": output_format,
                    "timestamp": datetime.now().isoformat(),
                    "max_lines": max_lines
                },
                "stream_content": "\n".join(content_lines),
                "truncated": truncated,
                "tips": {
                    "ascii": "文本格式，适合HTTP等协议",
                    "hex": "十六进制格式，适合二进制数据",
                    "stream_index": "从0开始的流序号"
                }
            }, ensure_ascii=False, indent=2)
            
        except subprocess.CalledProcessError as e:
            return json.dumps({
                "status": "error",
                "error": str(e.stderr if e.stderr else e)
            }, ensure_ascii=False, indent=2)

    def follow_udp_stream(self, file_path: str, stream_index: int = 0,
                          output_format: str = "ascii", max_lines: int = 2000) -> str:
        """
        追踪并重组 UDP 流
        """
        if not os.path.exists(file_path):
            return json.dumps({
                "status": "error",
                "error": f"找不到文件: {file_path}"
            }, ensure_ascii=False, indent=2)
        
        valid_formats = ["ascii", "hex", "raw"]
        if output_format not in valid_formats:
            output_format = "ascii"
        
        cmd = [self.tshark_path, "-r", file_path, "-q",
               "-z", f"follow,udp,{output_format},{stream_index}"]
        
        try:
            proc = subprocess.run(cmd, capture_output=True, text=True, check=True)
            output = proc.stdout
            
            lines = output.split("\n")
            content_lines = [l for l in lines if l.strip() and "====" not in l and "Node" not in l]
            truncated = False
            if max_lines > 0 and len(content_lines) > max_lines:
                truncated = True
                content_lines = content_lines[:max_lines]
            
            return json.dumps({
                "status": "success",
                "metadata": {
                    "file": file_path,
                    "stream_index": stream_index,
                    "format": output_format,
                    "timestamp": datetime.now().isoformat(),
                    "max_lines": max_lines
                },
                "stream_content": "\n".join(content_lines),
                "truncated": truncated
            }, ensure_ascii=False, indent=2)
            
        except subprocess.CalledProcessError as e:
            return json.dumps({
                "status": "error",
                "error": str(e.stderr if e.stderr else e)
            }, ensure_ascii=False, indent=2)

    # ========================================================================
    # HTTP 对象提取工具
    # ========================================================================

    def extract_http_objects(self, file_path: str, output_dir: str = "",
                             max_objects: int = 50) -> str:
        """
        从 HTTP 流量中提取对象（文件、图片等）
        """
        if not os.path.exists(file_path):
            return json.dumps({
                "status": "error",
                "error": f"找不到文件: {file_path}"
            }, ensure_ascii=False, indent=2)
        
        # 如果没有指定输出目录，创建临时目录
        if not output_dir:
            output_dir = os.path.join(os.path.dirname(file_path), "http_objects")
        
        # 首先获取 HTTP 对象列表信息
        fields = [
            "frame.number",
            "ip.src",
            "ip.dst",
            "http.request.method",
            "http.request.uri",
            "http.response.code",
            "http.content_type",
            "http.content_length",
            "http.host",
            "http.user_agent",
            "http.file_data",
        ]
        
        cmd = [self.tshark_path, "-r", file_path, "-Y", "http", "-T", "fields"]
        for f in fields:
            cmd.extend(["-e", f])
        cmd.extend(["-E", "separator=|", "-c", str(max_objects * 2)])
        
        try:
            proc = subprocess.run(cmd, capture_output=True, text=True, check=True)
            lines = proc.stdout.strip().split("\n") if proc.stdout.strip() else []
            
            http_objects = []
            for line in lines:
                if not line.strip():
                    continue
                parts = line.split("|")
                obj = {
                    "frame_number": parts[0] if len(parts) > 0 else "",
                    "src_ip": parts[1] if len(parts) > 1 else "",
                    "dst_ip": parts[2] if len(parts) > 2 else "",
                    "method": parts[3] if len(parts) > 3 else "",
                    "uri": parts[4] if len(parts) > 4 else "",
                    "response_code": parts[5] if len(parts) > 5 else "",
                    "content_type": parts[6] if len(parts) > 6 else "",
                    "content_length": parts[7] if len(parts) > 7 else "",
                    "host": parts[8] if len(parts) > 8 else "",
                    "user_agent": parts[9] if len(parts) > 9 else "",
                }
                if any(obj.values()):
                    http_objects.append(obj)
            
            return json.dumps({
                "status": "success",
                "metadata": {
                    "file": file_path,
                    "timestamp": datetime.now().isoformat()
                },
                "total_http_objects": len(http_objects),
                "objects": http_objects[:max_objects],
                "tips": {
                    "导出文件": f"使用 tshark --export-objects http,{output_dir} 可导出文件",
                    "content_type": "MIME类型，标识文件类型"
                }
            }, ensure_ascii=False, indent=2)
            
        except subprocess.CalledProcessError as e:
            return json.dumps({
                "status": "error",
                "error": str(e.stderr if e.stderr else e)
            }, ensure_ascii=False, indent=2)

    # ========================================================================
    # DNS 深度分析工具
    # ========================================================================

    def analyze_dns_detail(self, file_path: str, max_packets: int = 100) -> str:
        """
        DNS 协议深度分析
        包括查询类型、响应记录等
        """
        if not os.path.exists(file_path):
            return json.dumps({
                "status": "error",
                "error": f"找不到文件: {file_path}"
            }, ensure_ascii=False, indent=2)
        
        fields = [
            "frame.number",
            "frame.time_relative",
            "ip.src",
            "ip.dst",
            "dns.id",
            "dns.flags.response",
            "dns.qry.name",
            "dns.qry.type",
            "dns.resp.name",
            "dns.resp.type",
            "dns.a",
            "dns.aaaa",
            "dns.cname",
            "dns.mx",
            "dns.ns",
            "dns.txt",
            "dns.resp.ttl",
        ]
        
        cmd = [self.tshark_path, "-r", file_path, "-Y", "dns", "-T", "fields"]
        for f in fields:
            cmd.extend(["-e", f])
        cmd.extend(["-E", "separator=|", "-c", str(max_packets)])
        
        try:
            proc = subprocess.run(cmd, capture_output=True, text=True, check=True)
            lines = proc.stdout.strip().split("\n") if proc.stdout.strip() else []
            
            dns_type_names = {
                "1": "A (IPv4)",
                "2": "NS",
                "5": "CNAME",
                "6": "SOA",
                "12": "PTR",
                "15": "MX",
                "16": "TXT",
                "28": "AAAA (IPv6)",
                "33": "SRV",
                "255": "ANY",
            }
            
            dns_records = []
            for line in lines:
                if not line.strip():
                    continue
                parts = line.split("|")
                
                qry_type = parts[7] if len(parts) > 7 else ""
                resp_type = parts[9] if len(parts) > 9 else ""
                
                record = {
                    "frame_number": parts[0] if len(parts) > 0 else "",
                    "time_relative": parts[1] if len(parts) > 1 else "",
                    "src_ip": parts[2] if len(parts) > 2 else "",
                    "dst_ip": parts[3] if len(parts) > 3 else "",
                    "transaction_id": parts[4] if len(parts) > 4 else "",
                    "is_response": parts[5] == "1" if len(parts) > 5 else False,
                    "query_name": parts[6] if len(parts) > 6 else "",
                    "query_type": dns_type_names.get(qry_type, qry_type),
                    "response_name": parts[8] if len(parts) > 8 else "",
                    "response_type": dns_type_names.get(resp_type, resp_type),
                    "a_record": parts[10] if len(parts) > 10 else "",
                    "aaaa_record": parts[11] if len(parts) > 11 else "",
                    "cname_record": parts[12] if len(parts) > 12 else "",
                    "mx_record": parts[13] if len(parts) > 13 else "",
                    "ns_record": parts[14] if len(parts) > 14 else "",
                    "txt_record": parts[15] if len(parts) > 15 else "",
                    "ttl": parts[16] if len(parts) > 16 else "",
                }
                dns_records.append(record)
            
            # 统计域名查询
            domain_counter = Counter()
            for r in dns_records:
                if r["query_name"]:
                    domain_counter[r["query_name"]] += 1
            
            return json.dumps({
                "status": "success",
                "metadata": {
                    "file": file_path,
                    "timestamp": datetime.now().isoformat()
                },
                "total_dns_packets": len(dns_records),
                "records": dns_records,
                "domain_statistics": dict(domain_counter.most_common(20)),
                "tips": {
                    "A记录": "域名对应的IPv4地址",
                    "AAAA记录": "域名对应的IPv6地址",
                    "CNAME": "域名别名",
                    "MX": "邮件服务器",
                    "TTL": "缓存时间"
                }
            }, ensure_ascii=False, indent=2)
            
        except subprocess.CalledProcessError as e:
            return json.dumps({
                "status": "error",
                "error": str(e.stderr if e.stderr else e)
            }, ensure_ascii=False, indent=2)

    # ========================================================================
    # 安全检测与智能摘要工具
    # ========================================================================

    def detect_anomalies(self, file_path: str, max_packets: int = 5000) -> str:
        """
        检测流量中的异常和可疑模式
        包括端口扫描、异常重传等
        """
        if not os.path.exists(file_path):
            return json.dumps({
                "status": "error",
                "error": f"找不到文件: {file_path}"
            }, ensure_ascii=False, indent=2)
        
        anomalies = {
            "port_scan": [],
            "tcp_errors": [],
            "suspicious_connections": [],
            "malformed_packets": []
        }
        
        # 检测端口扫描（短时间内大量SYN包到不同端口）
        syn_cmd = [self.tshark_path, "-r", file_path, "-Y", 
                   "tcp.flags.syn == 1 and tcp.flags.ack == 0",
                   "-T", "fields", "-e", "ip.src", "-e", "ip.dst", 
                   "-e", "tcp.dstport", "-c", str(max_packets)]
        
        try:
            proc = subprocess.run(syn_cmd, capture_output=True, text=True, check=True)
            syn_lines = proc.stdout.strip().split("\n") if proc.stdout.strip() else []
            
            # 分析SYN包模式
            src_dst_ports = {}
            for line in syn_lines:
                if not line.strip():
                    continue
                parts = line.split("\t")
                if len(parts) >= 3:
                    key = f"{parts[0]}->{parts[1]}"
                    if key not in src_dst_ports:
                        src_dst_ports[key] = set()
                    src_dst_ports[key].add(parts[2])
            
            # 如果同一源到同一目标访问超过10个不同端口，可能是端口扫描
            for key, ports in src_dst_ports.items():
                if len(ports) > 10:
                    src, dst = key.split("->")
                    anomalies["port_scan"].append({
                        "source": src,
                        "target": dst,
                        "unique_ports": len(ports),
                        "sample_ports": list(ports)[:20]
                    })
        except:
            pass
        
        # 检测TCP错误
        error_cmd = [self.tshark_path, "-r", file_path, "-Y",
                     "tcp.analysis.flags", "-T", "fields",
                     "-e", "frame.number", "-e", "ip.src", "-e", "ip.dst",
                     "-e", "tcp.analysis.retransmission",
                     "-e", "tcp.analysis.duplicate_ack",
                     "-e", "tcp.analysis.lost_segment",
                     "-c", "100"]
        
        try:
            proc = subprocess.run(error_cmd, capture_output=True, text=True, check=True)
            error_lines = proc.stdout.strip().split("\n") if proc.stdout.strip() else []
            
            retrans_count = 0
            dup_ack_count = 0
            lost_count = 0
            
            for line in error_lines:
                if not line.strip():
                    continue
                parts = line.split("\t")
                if len(parts) >= 6:
                    if parts[3]:
                        retrans_count += 1
                    if parts[4]:
                        dup_ack_count += 1
                    if parts[5]:
                        lost_count += 1
            
            anomalies["tcp_errors"] = {
                "retransmissions": retrans_count,
                "duplicate_acks": dup_ack_count,
                "lost_segments": lost_count,
                "total_error_packets": len(error_lines)
            }
        except:
            pass
        
        # 检测畸形包
        malformed_cmd = [self.tshark_path, "-r", file_path, "-Y",
                         "_ws.malformed", "-T", "fields",
                         "-e", "frame.number", "-e", "frame.protocols",
                         "-c", "50"]
        
        try:
            proc = subprocess.run(malformed_cmd, capture_output=True, text=True, check=True)
            malformed_lines = proc.stdout.strip().split("\n") if proc.stdout.strip() else []
            
            for line in malformed_lines:
                if not line.strip():
                    continue
                parts = line.split("\t")
                if len(parts) >= 2:
                    anomalies["malformed_packets"].append({
                        "frame": parts[0],
                        "protocols": parts[1]
                    })
        except:
            pass
        
        # 评估风险等级
        risk_level = "低"
        if anomalies["port_scan"]:
            risk_level = "高"
        elif anomalies["tcp_errors"].get("retransmissions", 0) > 50:
            risk_level = "中"
        elif anomalies["malformed_packets"]:
            risk_level = "中"
        
        return json.dumps({
            "status": "success",
            "metadata": {
                "file": file_path,
                "timestamp": datetime.now().isoformat()
            },
            "risk_level": risk_level,
            "anomalies": anomalies,
            "summary": {
                "port_scans_detected": len(anomalies["port_scan"]),
                "tcp_error_packets": anomalies["tcp_errors"].get("total_error_packets", 0),
                "malformed_packets": len(anomalies["malformed_packets"])
            },
            "tips": {
                "端口扫描": "同一源IP短时间内访问大量不同端口",
                "重传": "可能表示网络质量问题",
                "畸形包": "可能是攻击或协议实现问题"
            }
        }, ensure_ascii=False, indent=2)

    def generate_traffic_summary(self, file_path: str) -> str:
        """
        生成流量智能摘要报告
        包括协议分布、Top IP、时间线等
        """
        if not os.path.exists(file_path):
            return json.dumps({
                "status": "error",
                "error": f"找不到文件: {file_path}"
            }, ensure_ascii=False, indent=2)
        
        summary = {
            "basic_info": {},
            "protocol_distribution": {},
            "top_talkers": {},
            "top_ports": {},
            "timeline": {}
        }
        
        # 基本信息
        info_cmd = [self.tshark_path, "-r", file_path, "-q", "-z", "io,stat,0"]
        try:
            proc = subprocess.run(info_cmd, capture_output=True, text=True, check=True)
            summary["basic_info"]["raw_stats"] = proc.stdout[:1000]
        except:
            pass
        
        # 协议分布
        proto_cmd = [self.tshark_path, "-r", file_path, "-q", "-z", "io,phs"]
        try:
            proc = subprocess.run(proto_cmd, capture_output=True, text=True, check=True)
            lines = proc.stdout.strip().split("\n")
            protocols = {}
            for line in lines:
                if "frames" in line and "bytes" in line:
                    parts = line.strip().split()
                    if len(parts) >= 1:
                        proto_name = parts[0]
                        protocols[proto_name] = line.strip()
            summary["protocol_distribution"] = protocols
        except:
            pass
        
        # Top IP地址
        ip_cmd = [self.tshark_path, "-r", file_path, "-q", "-z", "endpoints,ip"]
        try:
            proc = subprocess.run(ip_cmd, capture_output=True, text=True, check=True)
            summary["top_talkers"]["raw"] = proc.stdout[:2000]
        except:
            pass
        
        # Top 端口
        port_fields_cmd = [self.tshark_path, "-r", file_path, "-T", "fields",
                          "-e", "tcp.dstport", "-e", "udp.dstport", "-c", "5000"]
        try:
            proc = subprocess.run(port_fields_cmd, capture_output=True, text=True, check=True)
            ports = []
            for line in proc.stdout.strip().split("\n"):
                if line.strip():
                    parts = line.split("\t")
                    for p in parts:
                        if p.strip():
                            ports.append(p.strip())
            
            port_counter = Counter(ports)
            summary["top_ports"] = dict(port_counter.most_common(15))
        except:
            pass
        
        # 会话统计
        conv_cmd = [self.tshark_path, "-r", file_path, "-q", "-z", "conv,tcp"]
        try:
            proc = subprocess.run(conv_cmd, capture_output=True, text=True, check=True)
            summary["tcp_conversations"] = proc.stdout[:2000]
        except:
            pass
        
        return json.dumps({
            "status": "success",
            "metadata": {
                "file": file_path,
                "timestamp": datetime.now().isoformat()
            },
            "summary": summary,
            "tips": {
                "用法": "此摘要提供流量的整体概览",
                "深入分析": "使用其他工具进行特定协议的详细分析"
            }
        }, ensure_ascii=False, indent=2)

    def get_conversation_graph(self, file_path: str, max_conversations: int = 100) -> str:
        """
        获取 IP 通信关系图谱数据
        可用于可视化
        """
        if not os.path.exists(file_path):
            return json.dumps({
                "status": "error",
                "error": f"找不到文件: {file_path}"
            }, ensure_ascii=False, indent=2)
        
        fields = [
            "ip.src",
            "ip.dst",
            "frame.len",
            "_ws.col.Protocol",
        ]
        
        cmd = [self.tshark_path, "-r", file_path, "-T", "fields"]
        for f in fields:
            cmd.extend(["-e", f])
        cmd.extend(["-E", "separator=|", "-c", str(max_conversations * 50)])
        
        try:
            proc = subprocess.run(cmd, capture_output=True, text=True, check=True)
            lines = proc.stdout.strip().split("\n") if proc.stdout.strip() else []
            
            # 统计 IP 对之间的通信
            conversations = {}
            nodes = set()
            
            for line in lines:
                if not line.strip():
                    continue
                parts = line.split("|")
                if len(parts) >= 3:
                    src = parts[0]
                    dst = parts[1]
                    size = int(parts[2]) if parts[2].isdigit() else 0
                    proto = parts[3] if len(parts) > 3 else ""
                    
                    if src and dst:
                        nodes.add(src)
                        nodes.add(dst)
                        key = f"{src}|{dst}"
                        if key not in conversations:
                            conversations[key] = {
                                "packets": 0,
                                "bytes": 0,
                                "protocols": set()
                            }
                        conversations[key]["packets"] += 1
                        conversations[key]["bytes"] += size
                        if proto:
                            conversations[key]["protocols"].add(proto)
            
            # 转换为图谱格式
            graph_nodes = [{"id": ip, "label": ip} for ip in nodes]
            graph_edges = []
            
            for key, data in sorted(conversations.items(), 
                                    key=lambda x: x[1]["bytes"], 
                                    reverse=True)[:max_conversations]:
                src, dst = key.split("|")
                graph_edges.append({
                    "source": src,
                    "target": dst,
                    "packets": data["packets"],
                    "bytes": data["bytes"],
                    "protocols": list(data["protocols"])
                })
            
            return json.dumps({
                "status": "success",
                "metadata": {
                    "file": file_path,
                    "timestamp": datetime.now().isoformat()
                },
                "graph": {
                    "nodes": graph_nodes,
                    "edges": graph_edges,
                    "total_nodes": len(graph_nodes),
                    "total_edges": len(graph_edges)
                },
                "tips": {
                    "用法": "此数据可用于网络拓扑可视化",
                    "nodes": "网络中的IP地址",
                    "edges": "IP之间的通信关系和数据量"
                }
            }, ensure_ascii=False, indent=2)
            
        except subprocess.CalledProcessError as e:
            return json.dumps({
                "status": "error",
                "error": str(e.stderr if e.stderr else e)
            }, ensure_ascii=False, indent=2)

# ============================================================================
# 工具注册辅助函数
# ============================================================================

def register_wireshark_tools(server: SSEMCPServer, wireshark: WiresharkMCP):
    """将 Wireshark 功能注册为 MCP 工具"""
    
    # list_interfaces
    server.register_tool(
        name="list_interfaces",
        description="列出所有可用的网络接口，返回接口名称和描述信息",
        handler=wireshark.list_interfaces,
        input_schema={
            "type": "object",
            "properties": {},
            "required": []
        }
    )
    
    # capture_live
    server.register_tool(
        name="capture_live",
        description="实时抓包分析。需要指定网络接口，可设置抓包时长和过滤器",
        handler=wireshark.capture_live,
        input_schema={
            "type": "object",
            "properties": {
                "interface": {"type": "string", "description": "网络接口名称"},
                "duration": {"type": "integer", "description": "抓包持续时间(秒)，默认10秒", "default": 10},
                "filter": {"type": "string", "description": "抓包过滤器表达式", "default": ""},
                "max_packets": {"type": "integer", "description": "最大数据包数量，默认100", "default": 100}
            },
            "required": ["interface"]
        }
    )
    
    # analyze_pcap
    server.register_tool(
        name="analyze_pcap",
        description="分析 pcap/pcapng 文件内容，支持过滤器",
        handler=wireshark.analyze_pcap,
        input_schema={
            "type": "object",
            "properties": {
                "file_path": {"type": "string", "description": "pcap 文件路径"},
                "filter": {"type": "string", "description": "显示过滤器表达式", "default": ""},
                "max_packets": {"type": "integer", "description": "最大数据包数量，默认100", "default": 100}
            },
            "required": ["file_path"]
        }
    )
    
    # get_protocols
    server.register_tool(
        name="get_protocols",
        description="获取 tshark 支持的所有协议列表",
        handler=wireshark.get_protocols,
        input_schema={
            "type": "object",
            "properties": {},
            "required": []
        }
    )
    
    # get_packet_statistics
    server.register_tool(
        name="get_packet_statistics",
        description="获取 pcap 文件的统计信息，包括 I/O 统计、IP 会话和端点统计",
        handler=wireshark.get_packet_statistics,
        input_schema={
            "type": "object",
            "properties": {
                "file_path": {"type": "string", "description": "pcap 文件路径"},
                "filter": {"type": "string", "description": "显示过滤器表达式", "default": ""}
            },
            "required": ["file_path"]
        }
    )
    
    # extract_fields
    server.register_tool(
        name="extract_fields",
        description="从 pcap 文件中提取特定字段信息，返回字段值统计",
        handler=wireshark.extract_fields,
        input_schema={
            "type": "object",
            "properties": {
                "file_path": {"type": "string", "description": "pcap 文件路径"},
                "fields": {"type": "array", "items": {"type": "string"}, "description": "要提取的字段列表，如 ['ip.src', 'ip.dst']"},
                "filter": {"type": "string", "description": "显示过滤器表达式", "default": ""},
                "max_packets": {"type": "integer", "description": "最大数据包数量，默认5000", "default": 5000}
            },
            "required": ["file_path", "fields"]
        }
    )
    
    # analyze_protocols
    server.register_tool(
        name="analyze_protocols",
        description="分析特定协议的数据包，如 http、tcp、dns 等",
        handler=wireshark.analyze_protocols,
        input_schema={
            "type": "object",
            "properties": {
                "file_path": {"type": "string", "description": "pcap 文件路径"},
                "protocol": {"type": "string", "description": "协议名称，如 http, tcp, dns", "default": ""},
                "max_packets": {"type": "integer", "description": "最大数据包数量，默认100", "default": 100}
            },
            "required": ["file_path"]
        }
    )
    
    # analyze_errors
    server.register_tool(
        name="analyze_errors",
        description="分析数据包中的错误，包括畸形包、TCP 重传、重复 ACK、丢失段等",
        handler=wireshark.analyze_errors,
        input_schema={
            "type": "object",
            "properties": {
                "file_path": {"type": "string", "description": "pcap 文件路径"},
                "error_type": {
                    "type": "string",
                    "description": "错误类型: all/malformed/tcp/retransmission/duplicate_ack/lost_segment",
                    "default": "all",
                    "enum": ["all", "malformed", "tcp", "retransmission", "duplicate_ack", "lost_segment"]
                },
                "max_packets": {"type": "integer", "description": "最大数据包数量，默认5000", "default": 5000}
            },
            "required": ["file_path"]
        }
    )
    
    # ========================================================================
    # 新增工具注册 - TLS/SSL 分析
    # ========================================================================
    
    # analyze_tls_handshake
    server.register_tool(
        name="analyze_tls_handshake",
        description="分析 TLS 握手过程，提取 random 随机数、cipher_suites 加密套件、证书、签名等关键信息。期末考试重点！",
        handler=wireshark.analyze_tls_handshake,
        input_schema={
            "type": "object",
            "properties": {
                "file_path": {"type": "string", "description": "pcap 文件路径"},
                "stream_index": {"type": "integer", "description": "TCP 流索引，-1 表示所有流", "default": -1},
                "max_packets": {"type": "integer", "description": "最大数据包数量", "default": 100},
                "full_output": {"type": "boolean", "description": "是否输出完整字段（默认部分截断防止过长）", "default": False}
            },
            "required": ["file_path"]
        }
    )
    
    # extract_certificates
    server.register_tool(
        name="extract_certificates",
        description="从 TLS 流量中提取证书，包括签名证书和加密证书。支持查看证书序列号、公钥、签名值等",
        handler=wireshark.extract_certificates,
        input_schema={
            "type": "object",
            "properties": {
                "file_path": {"type": "string", "description": "pcap 文件路径"},
                "output_dir": {"type": "string", "description": "证书导出目录（可选）", "default": ""},
                "max_packets": {"type": "integer", "description": "最大数据包数量", "default": 100},
                "full_output": {"type": "boolean", "description": "是否输出完整字段（默认截断）", "default": False}
            },
            "required": ["file_path"]
        }
    )
    
    # get_cipher_suites
    server.register_tool(
        name="get_cipher_suites",
        description="提取 TLS ClientHello/ServerHello 中的加密套件列表。考试重点：找出四个套件！",
        handler=wireshark.get_cipher_suites,
        input_schema={
            "type": "object",
            "properties": {
                "file_path": {"type": "string", "description": "pcap 文件路径"},
                "max_packets": {"type": "integer", "description": "最大数据包数量", "default": 50}
            },
            "required": ["file_path"]
        }
    )
    
    # ========================================================================
    # 新增工具注册 - IPSec/ISAKMP 分析
    # ========================================================================
    
    # analyze_ipsec
    server.register_tool(
        name="analyze_ipsec",
        description="分析 IPSec ESP/AH 协议包，提取 SPI、序列号等信息",
        handler=wireshark.analyze_ipsec,
        input_schema={
            "type": "object",
            "properties": {
                "file_path": {"type": "string", "description": "pcap 文件路径"},
                "max_packets": {"type": "integer", "description": "最大数据包数量", "default": 100}
            },
            "required": ["file_path"]
        }
    )
    
    # analyze_isakmp
    server.register_tool(
        name="analyze_isakmp",
        description="分析 IKE/ISAKMP 密钥交换协议。期末考试重点：分析主模式前四个包、提取证书和DH公钥！",
        handler=wireshark.analyze_isakmp,
        input_schema={
            "type": "object",
            "properties": {
                "file_path": {"type": "string", "description": "pcap 文件路径"},
                "max_packets": {"type": "integer", "description": "最大数据包数量", "default": 100}
            },
            "required": ["file_path"]
        }
    )
    
    # ========================================================================
    # 新增工具注册 - 数字证书解析
    # ========================================================================
    
    # parse_certificate
    server.register_tool(
        name="parse_certificate",
        description="深度解析 X.509 数字证书，提取序列号、公钥、签名值、摘要值（支持国密SM3）等。期末考试重点！",
        handler=wireshark.parse_certificate,
        input_schema={
            "type": "object",
            "properties": {
                "file_path": {"type": "string", "description": "pcap 文件路径"},
                "cert_index": {"type": "integer", "description": "证书索引", "default": 0},
                "max_packets": {"type": "integer", "description": "最大数据包数量", "default": 50},
                "full_output": {"type": "boolean", "description": "是否输出完整字段（默认截断）", "default": False}
            },
            "required": ["file_path"]
        }
    )
    
    # extract_public_key
    server.register_tool(
        name="extract_public_key",
        description="从证书或流量中提取公钥。支持 RSA、SM2(512bit)、ECC 公钥。考试提示：SM2私钥256bit，公钥512bit",
        handler=wireshark.extract_public_key,
        input_schema={
            "type": "object",
            "properties": {
                "file_path": {"type": "string", "description": "pcap 文件路径"},
                "max_packets": {"type": "integer", "description": "最大数据包数量", "default": 50},
                "full_output": {"type": "boolean", "description": "是否输出完整字段（默认截断）", "default": False}
            },
            "required": ["file_path"]
        }
    )
    
    # get_signature_value
    server.register_tool(
        name="get_signature_value",
        description="提取数字签名信息，包括证书签名、ServerKeyExchange签名、SM2签名(r,s)等。考试重点：找公钥和签名值！",
        handler=wireshark.get_signature_value,
        input_schema={
            "type": "object",
            "properties": {
                "file_path": {"type": "string", "description": "pcap 文件路径"},
                "max_packets": {"type": "integer", "description": "最大数据包数量", "default": 50},
                "full_output": {"type": "boolean", "description": "是否输出完整字段（默认截断）", "default": False}
            },
            "required": ["file_path"]
        }
    )
    
    # ========================================================================
    # 新增工具注册 - TCP/UDP 流重组
    # ========================================================================
    
    # follow_tcp_stream
    server.register_tool(
        name="follow_tcp_stream",
        description="追踪并重组 TCP 流，完整查看会话内容。支持 ASCII/Hex/Raw 格式",
        handler=wireshark.follow_tcp_stream,
        input_schema={
            "type": "object",
            "properties": {
                "file_path": {"type": "string", "description": "pcap 文件路径"},
                "stream_index": {"type": "integer", "description": "TCP 流索引（从0开始）", "default": 0},
                "output_format": {
                    "type": "string",
                    "description": "输出格式: ascii/hex/raw",
                    "default": "ascii",
                    "enum": ["ascii", "hex", "raw"]
                },
                "max_lines": {"type": "integer", "description": "最大输出行数，<=0 表示不截断", "default": 2000}
            },
            "required": ["file_path"]
        }
    )
    
    # follow_udp_stream
    server.register_tool(
        name="follow_udp_stream",
        description="追踪并重组 UDP 流",
        handler=wireshark.follow_udp_stream,
        input_schema={
            "type": "object",
            "properties": {
                "file_path": {"type": "string", "description": "pcap 文件路径"},
                "stream_index": {"type": "integer", "description": "UDP 流索引（从0开始）", "default": 0},
                "output_format": {
                    "type": "string",
                    "description": "输出格式: ascii/hex/raw",
                    "default": "ascii",
                    "enum": ["ascii", "hex", "raw"]
                },
                "max_lines": {"type": "integer", "description": "最大输出行数，<=0 表示不截断", "default": 2000}
            },
            "required": ["file_path"]
        }
    )
    
    # ========================================================================
    # 新增工具注册 - HTTP/DNS 分析
    # ========================================================================
    
    # extract_http_objects
    server.register_tool(
        name="extract_http_objects",
        description="从 HTTP 流量中提取对象（文件、图片等），查看请求/响应详情",
        handler=wireshark.extract_http_objects,
        input_schema={
            "type": "object",
            "properties": {
                "file_path": {"type": "string", "description": "pcap 文件路径"},
                "output_dir": {"type": "string", "description": "导出目录（可选）", "default": ""},
                "max_objects": {"type": "integer", "description": "最大对象数量", "default": 50}
            },
            "required": ["file_path"]
        }
    )
    
    # analyze_dns_detail
    server.register_tool(
        name="analyze_dns_detail",
        description="DNS 协议深度分析，提取查询类型、响应记录、域名统计等",
        handler=wireshark.analyze_dns_detail,
        input_schema={
            "type": "object",
            "properties": {
                "file_path": {"type": "string", "description": "pcap 文件路径"},
                "max_packets": {"type": "integer", "description": "最大数据包数量", "default": 100}
            },
            "required": ["file_path"]
        }
    )
    
    # ========================================================================
    # 新增工具注册 - 安全检测与智能摘要
    # ========================================================================
    
    # detect_anomalies
    server.register_tool(
        name="detect_anomalies",
        description="检测流量中的异常和可疑模式，包括端口扫描、异常重传、畸形包等",
        handler=wireshark.detect_anomalies,
        input_schema={
            "type": "object",
            "properties": {
                "file_path": {"type": "string", "description": "pcap 文件路径"},
                "max_packets": {"type": "integer", "description": "最大数据包数量", "default": 5000}
            },
            "required": ["file_path"]
        }
    )
    
    # generate_traffic_summary
    server.register_tool(
        name="generate_traffic_summary",
        description="生成流量智能摘要报告，包括协议分布、Top IP/端口、会话统计等",
        handler=wireshark.generate_traffic_summary,
        input_schema={
            "type": "object",
            "properties": {
                "file_path": {"type": "string", "description": "pcap 文件路径"}
            },
            "required": ["file_path"]
        }
    )
    
    # get_conversation_graph
    server.register_tool(
        name="get_conversation_graph",
        description="获取 IP 通信关系图谱数据，可用于网络拓扑可视化",
        handler=wireshark.get_conversation_graph,
        input_schema={
            "type": "object",
            "properties": {
                "file_path": {"type": "string", "description": "pcap 文件路径"},
                "max_conversations": {"type": "integer", "description": "最大会话数量", "default": 100}
            },
            "required": ["file_path"]
        }
    )
    
    logger.info(f"已注册 {len(server.tool_registry.tools)} 个 Wireshark 工具（含 15 个新增高级工具）")

# ============================================================================
# 主入口
# ============================================================================

def main():
    parser = argparse.ArgumentParser(description="Rainy MCP 服务器 (SSE)")
    parser.add_argument("--tshark-path", default="tshark", help="tshark 可执行文件路径")
    parser.add_argument("--host", default="127.0.0.1", help="服务器主机地址")
    parser.add_argument("--port", type=int, default=3000, help="服务器端口")
    args = parser.parse_args()
    
    # 获取系统信息
    info = {
        "python_version": platform.python_version(),
        "os_platform": platform.platform()
    }
    logger.info(f"Python: {info['python_version']}, OS: {info['os_platform']}")
    
    try:
        # 初始化 Wireshark
        wireshark = WiresharkMCP(args.tshark_path)
        logger.info(f"tshark 版本: {wireshark._get_tshark_version()}")
        
        # 创建 SSE MCP 服务器
        server = SSEMCPServer(host=args.host, port=args.port)
        
        # 注册工具
        register_wireshark_tools(server, wireshark)
        
        # 运行服务器
        server.run()
        
    except Exception as e:
        logger.error(f"服务器启动失败: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main() 
