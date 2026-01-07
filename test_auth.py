#!/usr/bin/env python3
"""
测试Nacos认证功能
这个脚本用于验证认证模块的基本功能
"""

import asyncio
import sys
import os

# 添加src目录到Python路径
sys.path.insert(0, os.path.join(os.path.dirname(__file__), 'src'))

from mcp_server_nacos.auth import NacosAuth

async def test_auth():
    """测试认证功能"""
    print("=== 测试Nacos认证模块 ===")

    # 测试配置 - 请根据实际情况修改
    host = "localhost"
    port = 8848
    username = "nacos"  # Nacos默认用户名
    password = "nacos"  # Nacos默认密码

    print(f"配置: host={host}, port={port}, username={username}")

    # 创建认证管理器
    auth = NacosAuth(host, port, username, password)

    print("\n1. 测试登录功能...")
    success = await auth.login()

    if success:
        print(f"✓ 登录成功!")
        print(f"  AccessToken: {auth.get_access_token()[:20]}...")
        print(f"  Token有效期: {auth.token_ttl}秒")
        print(f"  Token过期时间: {auth.token_expiry}")

        print("\n2. 测试token有效性检查...")
        if auth.is_token_valid():
            print("✓ Token有效")
        else:
            print("✗ Token无效或即将过期")

        print("\n3. 测试token刷新功能...")
        if await auth.refresh_token_if_needed():
            print("✓ Token刷新检查通过")
        else:
            print("✗ Token刷新失败")

        print("\n4. 测试确保有效token...")
        if await auth.ensure_valid_token():
            print("✓ 确保有效token成功")
        else:
            print("✗ 确保有效token失败")
    else:
        print("✗ 登录失败")
        print("  请检查:")
        print("  1. Nacos服务是否运行在指定地址")
        print("  2. 用户名密码是否正确")
        print("  3. Nacos是否启用了认证功能")

    print("\n=== 测试完成 ===")

if __name__ == "__main__":
    asyncio.run(test_auth())