# 联机服务器

`@ra2remake/server` 在独立的 Node.js 进程中运行房间、对局和 BOT。项目包依赖只有 `@ra2remake/engine`。网络和数据库使用 `ws` 与 `node-sqlite3-wasm`。使用 Node.js 22.15 或更新版本。

在工作区根运行 `npm run server` 或在本库运行 `npm start`。默认地址为 `ws://127.0.0.1:4180/battle`。通过 `http://127.0.0.1:4180/health` 检查模式、MOD 和地图数量。可设置 `SERVER_HOST`、`SERVER_PORT`、`SERVER_DATABASE`、`SERVER_ORIGINS` 和 `RTS_ASSETS`。SQLite 数据库默认保存在工作区的 `.local/server/matches.sqlite`。用户名没有密码保护，请只在可信网络使用。

启动器优先使用同级工程和 `mods/` 中的包，也可从安装的 npm 包读取已构建的引擎和 MOD。基本对战需要 `mechanics`、`ra2` 和可用地图。可选装 `yr-mechanics`、`yr`、`bots` 和其他地图或规则包。使用官方地图时需提供地图逻辑文件。自带地图逻辑的 MOD 可独立使用。服务器不扫描用户地图库。

`startServer({port: 0, database: ':memory:'})` 可供集成测试分配临时端口和数据库。使用返回值的 `url` 连接并在结束时执行 `await server.close()`。命令行入口收到 SIGINT 或 SIGTERM 时会收尾存档，只有启用公开录像的对局会持久化录像。

服务器使用第 2 版联机协议。房间创建后即可加入。颜色和出生点由服务器检查冲突，允许多人同队。真人参战者全部准备、确认规则和加载完成后才会开局。每个房间最多有 20 位观众，服务器按观战及战败规则分发只读视角。公开录像支持按房名、地图和参战用户名搜索。
