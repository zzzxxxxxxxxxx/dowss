"""接受连接但不回包并立即关闭，用来触发隧道侧的无数据切代理重试。"""
import socket

s = socket.socket()
s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
s.bind(('127.0.0.1', 18001))
s.listen(32)
print('silent listener ready on 127.0.0.1:18001', flush=True)
while True:
    c, _ = s.accept()
    c.close()
