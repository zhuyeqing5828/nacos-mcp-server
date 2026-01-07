from unittest import case

from . import nacos_tools
from .auth import NacosAuth
from typing import (
    Any,
    Mapping,
    Optional,
    Union
)
import httpx
import logging
import asyncio
from mcp.server.models import InitializationOptions
import mcp.types as types
from mcp.server import NotificationOptions, Server
import mcp.server.stdio

logger = logging.getLogger('mcp_server_nacos')
logger.info("Starting Nacos MCP Server")

USER_AGENT = 'Nacos-MCP-Server:v0.1.2'

class Result:
    def __init__(self, code: int, message: str, data: Any):
        self.code = code
        self.message = message
        self.data = data

    def is_success(self) -> bool:
        return self.code == httpx.codes.OK

class NacosServer:
    def __init__(self, host: str, port: int, access_token: str = "", username: str = "", password: str = ""):
        self.host = host
        self.port = port

        # 初始化认证管理器
        self.auth = None
        if username and password:
            self.auth = NacosAuth(host, port, username, password)
            self.access_token = ""
        else:
            self.access_token = access_token

        # 定期刷新token的任务
        self._refresh_task = None

    async def start(self):
        """启动认证管理，如果使用用户名密码则尝试登录"""
        if self.auth:
            success = await self.auth.ensure_valid_token()
            if success:
                self.access_token = self.auth.get_access_token()
                # 启动定期刷新任务
                self._start_periodic_refresh()
            else:
                logger.error("Failed to login with username/password")
                raise Exception("Authentication failed")
        else:
            logger.info("Using provided access_token directly")

    async def stop(self):
        """停止认证管理"""
        if self._refresh_task:
            self._refresh_task.cancel()
            try:
                await self._refresh_task
            except asyncio.CancelledError:
                pass

    def _start_periodic_refresh(self):
        """启动定期刷新token的任务"""
        if self.auth:
            self._refresh_task = asyncio.create_task(self._periodic_refresh())

    async def _periodic_refresh(self):
        """定期刷新token"""
        try:
            while True:
                # 等待token有效期的一半时间后刷新
                if self.auth and self.auth.token_ttl:
                    wait_time = self.auth.token_ttl // 2
                    await asyncio.sleep(wait_time)

                    logger.info("Periodic token refresh triggered")
                    if await self.auth.refresh_token_if_needed():
                        self.access_token = self.auth.get_access_token()
                        logger.info("Token refreshed successfully")
                    else:
                        logger.warning("Periodic token refresh failed")
        except asyncio.CancelledError:
            logger.info("Periodic refresh task cancelled")
        except Exception as e:
            logger.error(f"Error in periodic refresh: {str(e)}")

    async def get(self, name:str, url: str, params: Any = None) -> str:
        """异步GET请求，支持token自动刷新"""
        url = f'http://{self.host}:{self.port}{url}'
        logger.debug(f'GET {url} with params {params}')

        # 尝试请求，如果失败则刷新token重试
        for attempt in range(2):  # 最多尝试2次
            result = await self._request(url, params=params)
            if result is None:
                return "Unexpected error: None result handled."

            if result.is_success():
                return str(result.data)

            # 如果是认证错误且使用用户名密码，尝试刷新token
            if (result.code in [httpx.codes.UNAUTHORIZED, httpx.codes.FORBIDDEN]
                    and self.auth and attempt == 0):
                logger.info(f"Authentication failed, attempting to refresh token (attempt {attempt + 1})")
                if await self.auth.refresh_token_if_needed():
                    self.access_token = self.auth.get_access_token()
                    continue  # 使用新token重试

            return f'Do {name} failed with message: {result.message}'

        return f'Do {name} failed after token refresh attempts'

    async def _request(self, url: str, params: Mapping[str, Optional[Union[str, int, float, bool]]] | None = None) -> Result | None:
        """异步请求到Nacos API，支持错误处理"""
        headers = {
            "User-Agent": USER_AGENT,
            "AccessToken": self.access_token
        }

        async with httpx.AsyncClient() as client:
            try:
                response = await client.get(url, headers=headers, timeout=30.0, params=params)
                if response.status_code == httpx.codes.OK:
                    return Result(response.status_code, response.text, response.json())
                if response.status_code in [httpx.codes.UNAUTHORIZED, httpx.codes.FORBIDDEN]:
                    return Result(response.status_code, "UnAuthorized request to Nacos, please make sure the accessToken is validated.", None)
                response.raise_for_status()
            except httpx.HTTPStatusError as e:
                return Result(e.response.status_code, str(e), None)
            except Exception as e:
                return Result(httpx.codes.INTERNAL_SERVER_ERROR, str(e), None)

async def main(host: str, port: int, access_token: str = "", username: str = "", password: str = ""):
    logger.info(f"Starting Nacos MCP Server on {host}:{port}")
    nacos = NacosServer(host, port, access_token, username, password)

    # 启动认证管理
    await nacos.start()

    server = Server("mcp-nacos")

    @server.list_tools()
    async def handle_list_tools() -> list[types.Tool]:
        """List available tools"""
        return [
            nacos_tools.NacosListNamespacesTool(),
            nacos_tools.NacosListServices(),
            nacos_tools.NacosGetService(),
            nacos_tools.NacosListInstances(),
            nacos_tools.NacosListServiceSubscribers(),
            nacos_tools.NacosListConfigs(),
            nacos_tools.NacosGetConfig(),
            nacos_tools.NacosListConfigHistory(),
            nacos_tools.NacosGetConfigHistory(),
            nacos_tools.NacosListConfigListeners(),
            nacos_tools.NacosListListenedConfigs(),
        ]

    @server.call_tool()
    async def call_tool(name: str, arguments: dict) -> list[types.TextContent]:
        try:
            match name:
                case nacos_tools.NacosToolNames.LIST_NAMESPACES:
                    url = nacos_tools.NacosListNamespacesTool().url
                    result = await nacos.get(name, url, arguments)
                    return [types.TextContent(type="text", text=result)]
                case nacos_tools.NacosToolNames.LIST_SERVICES:
                    url = nacos_tools.NacosListServices().url
                    result = await nacos.get(name, url, arguments)
                    return [types.TextContent(type="text", text=result)]
                case nacos_tools.NacosToolNames.GET_SERVICE:
                    url = nacos_tools.NacosGetService().url
                    result = await nacos.get(name, url, arguments)
                    return [types.TextContent(type="text", text=result)]
                case nacos_tools.NacosToolNames.LIST_INSTANCES:
                    url = nacos_tools.NacosListInstances().url
                    result = await nacos.get(name, url, arguments)
                    return [types.TextContent(type="text", text=result)]
                case nacos_tools.NacosToolNames.LIST_SERVICE_SUBSCRIBERS:
                    url = nacos_tools.NacosListServiceSubscribers().url
                    result = await nacos.get(name, url, arguments)
                    return [types.TextContent(type="text", text=result)]
                case nacos_tools.NacosToolNames.LIST_CONFIGS:
                    url = nacos_tools.NacosListConfigs().url
                    result = await nacos.get(name, url, arguments)
                    return [types.TextContent(type="text", text=result)]
                case nacos_tools.NacosToolNames.GET_CONFIG:
                    url = nacos_tools.NacosGetConfig().url
                    result = await nacos.get(name, url, arguments)
                    return [types.TextContent(type="text", text=result)]
                case nacos_tools.NacosToolNames.LIST_CONFIG_HISTORY:
                    url = nacos_tools.NacosListConfigHistory().url
                    result = await nacos.get(name, url, arguments)
                    return [types.TextContent(type="text", text=result)]
                case nacos_tools.NacosToolNames.GET_CONFIG_HISTORY:
                    url = nacos_tools.NacosGetConfigHistory().url
                    result = await nacos.get(name, url, arguments)
                    return [types.TextContent(type="text", text=result)]
                case nacos_tools.NacosToolNames.LIST_CONFIG_LISTENERS:
                    url = nacos_tools.NacosListConfigListeners().url
                    result = await nacos.get(name, url, arguments)
                    return [types.TextContent(type="text", text=result)]
                case nacos_tools.NacosToolNames.LIST_LISTENED_CONFIGS:
                    url = nacos_tools.NacosListListenedConfigs().url
                    result = await nacos.get(name, url, arguments)
                    return [types.TextContent(type="text", text=result)]
                case _:
                    raise ValueError(f"Unknown tool: {name}")

        except Exception as e:
            return [types.TextContent(type="text", text=str(e))]

    async with mcp.server.stdio.stdio_server() as (read_stream, write_stream):
        logger.info("Server running with stdio transport")
        try:
            await server.run(
                read_stream,
                write_stream,
                InitializationOptions(
                    server_name="nacos",
                    server_version="0.1.2",
                    capabilities=server.get_capabilities(
                        notification_options=NotificationOptions(),
                        experimental_capabilities={},
                    ),
                ),
            )
        finally:
            # 确保停止认证管理
            await nacos.stop()
