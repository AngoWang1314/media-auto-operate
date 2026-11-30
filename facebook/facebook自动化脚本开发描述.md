我想基于pinchtab做一个facebook的自动化发布短剧推广视频，使用nodejs写脚本，步骤如下：
1、进入脚本所在目录；

2、找到accounts.json中的wangpaizhimei的account和password，打开https://haiwai.yd126.com/h5/next/abroad/home，如果没有登录那就先登录，然后点击 英语 类别，接着一个卡片一个卡片地去获取卡片对应短剧的英文名称到videos\published.json中看看是否已经发布过，如果已经发布过那就选用下一个卡片对应的视频，如果当前分页都是发布过那就下一页，直到找到没有发布过的视频，然后点开 去推广赚钱 按钮，在弹出的弹窗中获取 推广文案  内容，短剧的英文名称和推广文案都记录到内存中；

3、然后跳转到https://app.bigspy.com/zh/adspy/ad-library，如果没有登录则到accounts.json中找bigspy的account和password，然后登录，接着在 常用 过滤中选 工具 和 勾选 短剧，接着在搜索框中输入 上面获取到的短剧的英文名称并点击搜索，在搜索结果中选择人气值最高的一条点击打开弹窗，把视频下载到videos下面；

4、接着找到accounts.json的facebook字段，遍历每个账号，通过账号的profileId打开浏览器，如果该账号没有profileId则创建一个profile, 然后跳转到https://www.facebook.com/，如果没有登录那先登录，登录遇到要校验使用账号的2fa到https://2fasml.com/获取校验码，然后新建的profile的profileId保存到该账号对应的记录中，以便下次使用, 遍历每个账号的不同主页发布视频，如果没有主页，那就先创建主页，信息来源于配置homepages.json，然后每个主页都发布一次对应的视频，发布完毕后把 短剧的英文名称 记录到videos\published.json中；

这个过程中网页操作要拟人化，脚本index.ts放到E:\codes\media-auto-operate\facebook下，你可以使用 computer-use 技能去探索网页