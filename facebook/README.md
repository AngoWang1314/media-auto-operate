# Facebook 短剧推广自动发布

脚本入口是 `index.ts`，通过 PinchTab 本地 HTTP API 操作独立 Chrome
profile。凭证从 `accounts.json` 读取，不会作为命令行参数传给 PinchTab，
也不会打印到日志。

## 前置条件

1. Windows 已安装 Node.js 22.6+、Google Chrome 和 PinchTab。
2. 在当前目录执行 `pinchtab --version` 能正常输出。
3. `accounts.json` 已填写：

   - `wangpaizhimei.account/password`
   - `bigspy.account/password`
   - 一个或多个 `facebook[].username/password`
   - Facebook 需要 2FA 时，填写 `twoFactorSecret`。该字段支持
     Base32 密钥或完整 `otpauth://` URI；也可暂时用 `2fa` 保存一个有效的
     6 位备用验证码。
   - `facebook[].profileId` 可留空。脚本创建 PinchTab profile 后会自动写回。

4. `homepages.json` 至少包含 5 条 `name` 非空的配置：

```json
[
  {
    "name": "Drama Lovers",
    "bio": "Short dramas, bold romances and stories you cannot stop watching."
  }
]
```

主页类别固定选择“Episode”；`bio` 会在创建完成后写入 `Add a bio → About you`。

随后在 `Personal details → Location` 输入 `the United States`，选择建议列表
第 4 项 `New York, New York` 并保存。

主页点击 `Create a Page` 后，脚本会在 Creator 向导中把 `logo.jpg` 同时上传为
主页头像和背景封面，随后执行 `Next → Skip → Done` 完成创建。

## 安全执行顺序

```powershell
cd E:\codes\media-auto-operate\facebook
npm run check-config
npm run prepare
npm run publish
```

`npm run prepare` 只登录王牌智媒和 BigSpy，连续选取 3 个未发布短剧、
取推广文案并下载视频。
不登录 Facebook、不创建主页、不发布。

王牌智媒使用一个独立标签页，三个短剧采集完后关闭。BigSpy 使用另一个标签页，
三个短剧的搜索、详情和下载都在同一标签页完成后再关闭。王牌智媒和 BigSpy
共用同一个 PinchTab profile。

Facebook TOTP 验证码由 Node.js 在本地计算，支持 Base32 密钥和完整的
`otpauth://totp/...` URI，不再打开第三方验证码网站。

王牌智媒/BigSpy 的共享 profileId 保存在 `source-profile.json`，后续运行优先
读取该文件复用。Facebook 每个账号的 profileId 保存在 `accounts.json` 对应
账号记录中，脚本登录成功后会再次写回绑定。

王牌智媒和 BigSpy 完成本次视频下载后会立即停止共用 profile 的浏览器实例，
不再占用资源；profile 数据仍保留，供下次运行直接复用。

PinchTab 管理服务及目标 profile 实例都会先检测：已经运行则直接复用，不会
重复启动；由脚本启动的浏览器实例会在结束时统一清理。

每个 Facebook 账号由一个独立子进程处理。该账号完成或失败后，会先关闭对应
profile 和浏览器，再让子进程退出；调度器收到退出事件后立即启动下一个账号，
释放并发槽位。

同一账号的全部子主页发布成功后，脚本会立即关闭该账号的 Facebook profile，
不需要等待其余账号或整个发布批次结束。

BigSpy 只读取搜索结果第一页，按“人气值”选择最高的一条，不翻页。若出现
“今日搜索次数已用完”，脚本会关闭提示并继续使用当前第一页结果。

`npm run publish` 等价于 `node --experimental-strip-types index.ts --yes`，
会创建 Facebook profile、按需登录账号、自动补齐到 5 个随机主页并发布视频。
发布前请核对选中的短剧和视频。

未登录时会直接使用 `accounts.json` 中的账号登录，不需要额外参数。出现
reCAPTCHA、2FA 或未知验证时，脚本默认允许在可见 Chrome 窗口中等待人工完成
验证，最多等待 60 秒；超时后关闭当前 profile 和浏览器并处理下一个账号。
出现自拍/真人验证时仍会立即停止，建议更换账号。

人工校验超时的账号会在 `accounts.json` 中自动写入 `needVerify: true`。后续
发布批次会跳过这些账号；人工完成校验后将该字段改为 `false` 或删除即可恢复。

## 主页规则

- 先从头像菜单进入 `See all profiles → See all Pages`，读取已有的受管子主页。
- 已有子主页按页面 ID 和名称双重去重，不会重复创建。
- 账号主页少于 5 个：保留已有主页，从 `homepages.json` 随机补建差额到 5 个。
- 账号主页已有 5 个或更多：不再创建主页。
- 三个视频发布前会先完成所有账号的主页预检；主页没有全部达到 5 个时不会开始发布。
- 创建主页的类别固定选择“Episode”，并验证类别已成功添加。
- 每个新建主页会在 Creator 向导中上传 `logo.jpg` 作为头像和背景图，然后依次
  点击 `Next`、`Skip`、`Done` 完成创建。
- 每个主页通过 `Meta Business Suite → More → Bulk upload reels` 发布当前短剧
  视频，填写推广文案后点击 `Publish`。
- 第一个主页单独发布；其余主页预打开 Business Suite 标签后并行发布。
- 每个并行任务在自己的发布弹窗出现后点击 `Done`，等待 3 秒后关闭该主页的
  Business Suite 标签。
- 后续主页的 `Add videos` 按钮可能显示在页面右上角；脚本通过视频文件输入框
  上传，不依赖按钮坐标。
- 页面跳转、身份切换、编辑器加载和描述写入都优先轮询实际 DOM 内容；内容
  就绪后立即继续，仅在点击节奏和上传检查等必要位置保留短延迟。
- 全部主页成功后才把英文短剧名追加到 `videos/published.json`。
- 中途失败时，已完成的主页写入 `videos/publish-state.json`。重跑不会重复
  发布已经成功的主页。

## 已确认的页面选择器

- 王牌智媒英语筛选：`div.lgusfw7.n1ikwabn`
- 王牌智媒卡片：`.lv8cf8m > .lswqcl8`
- 王牌智媒推广按钮：`.b14f895c`
- 王牌智媒推广文案：`.l3...` 区块中的 `.t384zc1`
- BigSpy 搜索结果：`[data-testid="ad-list-grid"] article`
- BigSpy 短剧筛选：`#is_theater`
- BigSpy 创意详情：`button[aria-label="创意详情"]`
- BigSpy 视频源：详情弹窗内 `<video>`

视频下载先尝试从 BigSpy 的 CDN URL 流式写入 `videos/`，网络中断时使用
`.part` 文件和 HTTP Range 断点续传；下载完整后才重命名为 `.mp4`。

Facebook 页面会因语言、账号和 A/B 测试变化。脚本使用“语义文字 +
字段标签 + DOM 路径”的多层回退；若 Facebook 改版，可在可见 Chrome 中观察
当前页面，再更新 `index.ts` 中对应的选择器。

若创建主页时 Facebook 要求真人验证或自拍视频，脚本不会尝试绕过或等待，
而是立即停止当前账号处理。请更换 Facebook 账号后重试。

## 主要参数

```text
--prepare-only        只准备文案和视频
--yes                 确认执行主页创建和发布
--check-config        检查配置、Chrome 和 PinchTab
--facebook-check      登录 Facebook，自动补齐到 5 个主页并检查，不发布
--headless            无头运行
--headed              有头运行（默认）
--port=9877           PinchTab 管理服务端口
--max-drama-pages=100
--max-result-pages=1
--delay-min-ms=350
--delay-max-ms=1200
```

短剧数量固定为 3 个，主页目标数量固定为 5 个，均不需要通过命令行传入。

运行日志写入 `logs/`，PinchTab profile 和浏览器状态写入 `.pinchtab/`。
不要把这两个目录或视频素材提交到公开仓库。
