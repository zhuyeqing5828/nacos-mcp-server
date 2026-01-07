"""
Nacos认证模块
支持用户名密码登录、accessToken获取和刷新
"""
import time
import httpx
from typing import Optional, Tuple
import logging

logger = logging.getLogger('mcp_server_nacos.auth')

class NacosAuth:
    """Nacos认证管理类"""

    def __init__(self, host: str, port: int, username: str, password: str):
        """
        初始化认证管理器

        Args:
            host: Nacos服务器主机
            port: Nacos服务器端口
            username: 用户名
            password: 密码
        """
        self.host = host
        self.port = port
        self.username = username
        self.password = password
        self.access_token: Optional[str] = None
        self.token_expiry: Optional[float] = None
        self.token_ttl: int = 18000  # 默认token有效期5小时（18000秒）

    def get_login_url(self) -> str:
        """获取登录URL"""
        return f'http://{self.host}:{self.port}/nacos/v3/auth/user/login'

    async def login(self) -> bool:
        """
        使用用户名密码登录Nacos，获取accessToken

        Returns:
            bool: 登录是否成功
        """
        url = self.get_login_url()
        data = {
            'username': self.username,
            'password': self.password
        }

        headers = {
            'Content-Type': 'application/x-www-form-urlencoded',
            'User-Agent': 'Nacos-MCP-Server:v0.1.2'
        }

        try:
            async with httpx.AsyncClient() as client:
                response = await client.post(url, data=data, headers=headers, timeout=30.0)

                if response.status_code == httpx.codes.OK:
                    result = response.json()
                    if result.get('accessToken'):
                        self.access_token = result['accessToken']
                        # 获取token有效期，默认为5小时
                        self.token_ttl = result.get('tokenTtl', 18000)
                        self.token_expiry = time.time() + self.token_ttl
                        logger.info(f"Login successful, token expires in {self.token_ttl} seconds")
                        return True
                    else:
                        logger.error(f"Login failed: No accessToken in response: {result}")
                        return False
                else:
                    logger.error(f"Login failed with status {response.status_code}: {response.text}")
                    return False

        except Exception as e:
            logger.error(f"Login exception: {str(e)}")
            return False

    def get_access_token(self) -> Optional[str]:
        """
        获取当前accessToken

        Returns:
            Optional[str]: accessToken，如果未登录则返回None
        """
        return self.access_token

    def is_token_valid(self) -> bool:
        """
        检查token是否有效（未过期）

        Returns:
            bool: token是否有效
        """
        if not self.access_token or not self.token_expiry:
            return False
        # 提前5分钟认为token即将过期，需要刷新
        return time.time() < (self.token_expiry - 300)

    def is_token_expired(self) -> bool:
        """
        检查token是否已过期

        Returns:
            bool: token是否已过期
        """
        return not self.is_token_valid()

    async def refresh_token_if_needed(self) -> bool:
        """
        如果需要则刷新token

        Returns:
            bool: token是否有效（刷新成功或无需刷新）
        """
        if self.is_token_valid():
            return True

        logger.info("Token expired or about to expire, refreshing...")
        return await self.login()

    async def ensure_valid_token(self) -> bool:
        """
        确保有有效的token，如果没有则尝试登录

        Returns:
            bool: 是否有有效的token
        """
        if self.access_token and self.is_token_valid():
            return True

        # 尝试登录获取新token
        return await self.login()