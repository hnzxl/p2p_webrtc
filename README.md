# WebRTC P2P 打洞通信

一个可直接部署到 GitHub Pages 的浏览器端 WebRTC P2P 通信示例，并包含 Python 编写的中间服务器。中间服务器负责：

- 按分组标识登记浏览器客户端；
- 返回同组内所有可连接节点；
- 转发 WebRTC offer、answer、ICE candidate 信令以完成 NAT 打洞；
- 在 P2P 打洞失败后，作为 WebSocket 隧道转发消息。

## 运行中间服务器

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python signaling_server.py --host 0.0.0.0 --port 8765
```

默认服务地址为 `ws://127.0.0.1:8765`。如果网页部署在 HTTPS（例如 GitHub Pages）上，中间服务器也需要通过 TLS 暴露为 `wss://`，否则浏览器会阻止混合内容连接。

## 运行浏览器客户端

直接打开 `index.html`，或把 `index.html`、`app.js`、`style.css` 发布到 GitHub Pages。页面中输入：

1. 中间服务器 WebSocket 地址；
2. 分组标识；
3. 可选的本机名称。

连接成功后，页面会显示同组内其它节点。选择一个节点后，客户端会创建两个 WebRTC DataChannel：

- `tcp`：可靠、有序，适合需要完整送达的消息；
- `udp`：不可靠、无序、低延迟，适合可丢包的消息；
- `tunnel`：显式或自动通过中间服务器转发；当 ICE 连接失败、断开或关闭后，非隧道消息会自动降级到隧道。

## 协议概览

客户端发送 `join` 后加入分组；服务器返回 `joined` 和 `peers`。浏览器之间通过服务器转发 `offer`、`answer`、`ice` 完成 WebRTC 握手。发送 `tunnel` 消息时，服务器只把消息转发给同组指定节点，不保存消息内容。


## 注意事项

浏览器不能直接打开系统级 TCP/UDP socket。本项目中的 `tcp` 和 `udp` 是 WebRTC DataChannel 的两种传输语义：`tcp` 使用可靠有序通道，`udp` 使用无序且不重传的低延迟通道。需要访问真实内网 TCP/UDP 服务时，应在浏览器对端旁边额外部署本地代理，把 DataChannel 消息转换为本机网络流量。

客户端会把浏览器节点 ID 保存在 `localStorage`，刷新页面后优先复用同一 ID；如果同组内发生 ID 冲突，中间服务器会自动分配带随机后缀的新 ID。
