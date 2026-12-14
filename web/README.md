# 洋葱观测台前端

## 源码入口

| 位置 | 职责 |
|---|---|
| src/App.tsx | 导航、路由和旧链接重定向 |
| src/components/RuntimeHealthBar.tsx | 顶部运行状态展示 |
| src/types/runtime.ts | 运行状态接口；由 src/types.ts 统一导出 |
| src/api.ts | JSON接口、鉴权和手动操作请求身份 |
| src/hooks | 查询刷新与表格排序 |
| src/lib | 格式化和页面共享语义 |

`/research`、`/strategy-lab`、`/shadow` 等旧地址继续按路由重定向；没有引用的 ResearchPage 包装文件已删除。仍被实际页面使用的研究接口和历史字段标签保留。

## 构建与验证

```sh
npm test
npm run build
```

`npm test` 运行 API、确认状态和 Vite 配置测试。API 测试用假 fetch 验证鉴权、并发令牌获取、请求身份和错误处理。

TypeScript 配置按 app/node 分开，根 tsconfig 只组织构建。增量缓存进入 `.cache/`，不再把 tsbuildinfo、vite.config.js、vite.config.d.ts 纳入版本控制；唯一 Vite 配置源是 vite.config.ts。Node 类型开发依赖已显式锁定。

Vite 开发代理读取项目根目录的 DASHBOARD_PORT，默认 8787，非法端口拒绝。此配置仅用于开发代理，不把 .env 或账号密钥传给浏览器。

正常构建输出到 dist，观测台会直接读取该目录。只验证而不覆盖在线页面时，可将输出指向临时目录：

```sh
npm run build -- --outDir /tmp/yangcong-web-check
```

前端整理没有修改后端交易规则、鉴权端点、手动操作载荷或页面布局。发布静态产物与验证构建分开处理。
