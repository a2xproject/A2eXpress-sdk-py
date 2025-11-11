# xintong_sdk/client.py
# 7天计划 - 客户端 SDK 核心

import asyncio
import json
import websockets
import uuid
from typing import Dict, Callable, Awaitable, List, Any

class XintongClient:
    """
    信通 (Xintong) 客户端。
    负责处理 WebSocket 连接、Agent 注册、消息路由和异步响应。
    """
    
    def __init__(self, agent_id: str, core_uri: str = "ws://localhost:8000", token: str = None):
        self.agent_id = agent_id
        self.core_uri = f"{core_uri}/ws/{self.agent_id}" # 路径包含 agent_id
        self.token = token # <-- 新增这一行
        
        self.ws: websockets.WebSocketClientProtocol = None
        self._is_connected = False
        self._listener_task: asyncio.Task = None
        
        # 存储异步请求的 "Future"
        # message_id -> asyncio.Future
        self.pending_responses: Dict[str, asyncio.Future] = {}
        
        # 存储此 Agent 提供的服务
        # "service:method" -> Callable
        self.handlers: Dict[str, Callable[..., Awaitable[Any]]] = {}

    async def connect(self, capabilities: List[str]):
        """
        连接到 Xintong Core，注册 Agent 并开始监听。
        """
        if self._is_connected:
            print(f"[{self.agent_id}] 已连接。")
            return

        try:
            # --- 新增：构建认证头部 ---
            headers = {}
            if self.token:
                headers["Authorization"] = f"Bearer {self.token}"
            else:
                # 我们现在将“警告”升级为“错误”，因为 Core 已经需要 Token
                print(f"[{self.agent_id}] 错误: 未提供 token。连接将被拒绝。")
                # (或者我们可以直接 'raise ValueError("Token is required")')
            # --- 结束 ---

            # 1. 连接 (并发送头部)
            self.ws = await websockets.connect(
                self.core_uri,
                extra_headers=headers # <-- 新增这一行
            )
            
            # 2. 发送 register 消息 (遵循 README 规范)
            register_msg = {
                "type": "register",
                "agent_id": self.agent_id,
                "capabilities": capabilities
            }
            await self.ws.send(json.dumps(register_msg))
            
            # 3. 等待 register_ack (遵循 README 规范)
            response_str = await self.ws.recv()
            response_data = json.loads(response_str)
            
            if response_data.get("type") == "register_ack" and response_data.get("status") == "success":
                self._is_connected = True
                # 4. 启动后台监听循环
                self._listener_task = asyncio.create_task(self._listen())
                print(f"[{self.agent_id}] 已连接并注册成功。")
            else:
                print(f"[{self.agent_id}] 注册失败: {response_data.get('message', '未知错误')}")
                await self.ws.close()

        except Exception as e:
            print(f"[{self.agent_id}] 连接失败: {e}")
            self._is_connected = False

    async def disconnect(self):
        """断开连接并清理。"""
        if not self._is_connected:
            return
            
        self._is_connected = False
        if self._listener_task:
            self._listener_task.cancel()
        
        if self.ws:
            await self.ws.close()
            
        print(f"[{self.agent_id}] 已断开连接。")

    async def _listen(self):
        """
        后台循环，负责接收所有消息并分发。
        """
        try:
            async for message in self.ws:
                try:
                    data = json.loads(message)
                except json.JSONDecodeError:
                    print(f"[{self.agent_id}] 收到无效 JSON: {message}")
                    continue
                
                msg_type = data.get("type")

                if msg_type == "request":
                    # 这是一个对 *我* 的请求，我需要处理它
                    asyncio.create_task(self._handle_request(data))
                    
                elif msg_type == "response":
                    # 这是 *我* 之前某个请求的响应
                    self._handle_response(data)
                    
                # (注意: Core 的心跳是在 Redis 层面处理的，SDK 不需要显式响应 PING)

        except websockets.exceptions.ConnectionClosed:
            print(f"[{self.agent_id}] 监听到连接关闭。")
        except asyncio.CancelledError:
            print(f"[{self.agent_id}] 监听器被取消。")
        finally:
            self._is_connected = False

    def _handle_response(self, data: dict):
        """将响应消息路由到正确的 pending Future。"""
        corr_id = data.get("correlation_id")
        if corr_id in self.pending_responses:
            future = self.pending_responses.pop(corr_id)
            future.set_result(data)
        else:
            print(f"[{self.agent_id}] 收到未知的响应: {corr_id}")

    async def _handle_request(self, data: dict):
        """处理一个传入的请求，查找 handler 并执行。"""
        service = data.get("service")
        method = data.get("method")
        handler_key = f"{service}:{method}"
        handler = self.handlers.get(handler_key)
        
        # 准备响应消息 (遵循 README 规范)
        response_msg = {
            "type": "response",
            "correlation_id": data.get("message_id"),
            "source_agent_id": self.agent_id,
            "target_agent_id": data.get("source_agent_id") # 回复给源
        }

        if handler:
            try:
                # 执行 handler
                payload = await handler(data.get("payload"))
                response_msg["status"] = 200
                response_msg["payload"] = payload
            except Exception as e:
                # Handler 执行出错
                response_msg["status"] = 500
                response_msg["payload"] = {"error": str(e)}
        else:
            # 没找到 handler
            response_msg["status"] = 404
            response_msg["payload"] = {"error": f"Service '{handler_key}' not found."}
            
        try:
            # 将响应发回
            await self.ws.send(json.dumps(response_msg))
        except Exception as e:
            print(f"[{self.agent_id}] 无法发送响应: {e}")

    # --- 公共 API ---

    def on_request(self, service: str, method: str):
        """
        一个装饰器，用于注册一个服务处理器。
        
        @client.on_request("math", "add")
        async def handle_add(payload):
            return payload['a'] + payload['b']
        """
        def decorator(func: Callable[..., Awaitable[Any]]):
            self.handlers[f"{service}:{method}"] = func
            print(f"[{self.agent_id}] 已注册 handler for 'service:{service}:{method}'")
            return func
        return decorator

    async def request(self, target_agent: str, service: str, method: str, payload: Any, timeout_sec: int = 10) -> dict:
        """
        向另一个 Agent 发送一个请求，并等待响应。
        """
        if not self._is_connected:
            raise ConnectionError("Client is not connected.")
            
        message_id = str(uuid.uuid4())
        
        # 准备请求 (遵循 README 规范)
        request_msg = {
            "type": "request",
            "message_id": message_id,
            "source_agent_id": self.agent_id,
            "target_agent_id": target_agent,
            "service": service,
            "method": method,
            "payload": payload
        }
        
        # 创建一个 "承诺"
        future = asyncio.get_event_loop().create_future()
        self.pending_responses[message_id] = future
        
        try:
            # 发送请求
            await self.ws.send(json.dumps(request_msg))
            
            # 异步等待 "承诺" 被兑现，带超时
            response = await asyncio.wait_for(future, timeout=timeout_sec)
            return response
            
        except asyncio.TimeoutError:
            # 超时后，清理 pending
            if message_id in self.pending_responses:
                self.pending_responses.pop(message_id)
            raise TimeoutError(f"Request {message_id} to {target_agent} timed out.")
        except Exception as e:
            if message_id in self.pending_responses:
                self.pending_responses.pop(message_id)
            raise e