from . import server
import asyncio
import argparse


def main():
    """Main entry point for the package."""
    parser = argparse.ArgumentParser(description='Nacos Server')
    parser.add_argument('--host', default='localhost', help='Host to connect to Nacos Server')
    parser.add_argument('--port', default='8848', help='Port to connect to Nacos Server')
    parser.add_argument('--access_token', default='', help='AccessToken to connect to Nacos Server if auth enabled')
    parser.add_argument('--username', default='', help='Username for Nacos authentication')
    parser.add_argument('--password', default='', help='Password for Nacos authentication')

    args = parser.parse_args()
    asyncio.run(server.main(args.host, args.port, args.access_token, args.username, args.password))


# Optionally expose other important items at package level
__all__ = ["main", "server"]