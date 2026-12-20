"""Enroll one box: python enroll.py https://platform.example box-001"""
import argparse
import getpass
import json
from urllib.parse import urlsplit
import httpx
from agent_config import load_device_token, save_device_token


def main():
    parser = argparse.ArgumentParser(description='领取节点凭据')
    parser.add_argument('origin')
    parser.add_argument('node_id')
    args = parser.parse_args()
    url = urlsplit(args.origin)
    if url.scheme != 'https' or not url.hostname or url.username or url.password or url.path not in ('','/') or url.query or url.fragment:
        parser.error('需要无路径、无凭据的 HTTPS 平台地址')
    if load_device_token(args.node_id):
        parser.error('该节点已有设备令牌，不覆盖')
    code = getpass.getpass('一次性准入码：').strip()
    response = httpx.post(args.origin.rstrip('/')+'/api/v1/nodes/enrollment/redeem', json={'node_id':args.node_id,'code':code},timeout=15)
    response.raise_for_status()
    token = response.json()['device_token']
    save_device_token(args.node_id, token)
    if load_device_token(args.node_id) != token:
        raise SystemExit('设备令牌保存失败，请联系管理员，勿重复使用已兑换准入码')
    print('准入完成。请使用相同节点 ID 启动 Agent。')


if __name__ == '__main__':
    main()
