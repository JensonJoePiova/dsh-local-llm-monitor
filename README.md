# DSH 调参实验记录器插件

监听 `agent/request-finish`，每次模型请求结束后自动记录调用配置、token 用量、
缓存命中率、耗时、显存占用与余量，并对 Llama 应用的每模型覆盖配置
（`%USERPROFILE%\.llama\models.user.ini`）做指纹快照——配置一变就标记实验分界点。
不注册工具，零 token 开销；只观察，不改变请求行为。

记录文件：`~/.dsh-local-llm-monitor/records.jsonl`（一行一条 JSON）。

## 启用方式

DSH 目前是开发者预览版，插件从官方仓库 checkout 挂载。在你的 DSH 目录下：

1. 把本插件的 `src/tuning-recorder.ts` 放到 DSH 仓库的 `scratch-plugin/src/` 下。
2. 创建 `scratch-plugin/cordis.yml`（路径换成你机器上的绝对路径）：

   ```yaml
   - insert:
       - id: tuning-recorder
         name: '/absolute/path/to/deepseek-harness/scratch-plugin/src/tuning-recorder.ts'
   ```

3. 启动时带上 patch：

   ```sh
   pnpm dsh web --patch ./scratch-plugin/cordis.yml
   ```

4. 终端出现 `[tuning-recorder] 已启用` 即成功。之后正常用 DSH 聊天即可，
   每轮自动记录；改完 llama.cpp 参数重启模型后，配置变化会被自动标记。

## 看记录

- 直接打开 `~/.dsh-local-llm-monitor/records.jsonl`；
- 或把文件发给 Muse，按配置指纹分组对比（改参前 vs 改参后）。

## 说明

- `approx_decode_tok_s` 是总耗时粗估（含预填充），只适合同配置纵向对比；
  精确 TTFT 需要监听流式分片，后续版本再加。
- 显存余量低于 1024 MiB 时终端会打印显存风险提示。
- 事件签名依据 deepseek-ai/deepseek-harness 官方仓库
  `docs/subsystems/core.zh.md`（2027-01-01 核对）；DSH 处于开发者预览阶段，
  升级 DSH 后若插件失效，把报错发给 Muse 修。

## 使用纪律与已知限制（互审结论）

- 配置指纹是「文件变更事件标记」，不等于已加载配置：改完参数重启模型后，
  首轮记录才算新实验起点。
- 显存为请求期间周期采样（2 秒间隔，全局共享采样器）的最小 free 值；
  短于采样间隔的尖峰仍可能漏检。
- 记录器扰动：采样 spawn 开销已节流合并，但未做开/关对照实测前，
  精确 tok/s 结论应标注「未扣除记录器扰动」。
- 崩溃时未落盘记录会丢失，结论分析需注意幸存者偏差；
  seq 缺口与 dropped_records 可识别丢失量。
- 字节指纹对注释/换行敏感，假分界会切碎样本，宁多标不漏标。
- 短请求窗口内零/一样本时 vram_window_min_free 记 null 或样本数如实标注，
  不能与长请求同等对待；并发共享采样时窗口最小值只证明该时段显存紧张，
  不归属某一轮。

## 封版裁决（2027-01-01）

经 Copilot 两轮审查 + 双 Muse 互审两轮，v2.1 正式封版，
定位「带明确限制的实验日志」。裁决：2 秒采样粒度接受为已知限制；
扰动标注未扣除先封版，精确 tok/s 结论前补开/关实测；
封版后迭代顺序：N2 Map 清理 + R4 dropped 累计 → R2 实验标记 → R6。

## 安装

```sh
dsh plugin --profile web add github:JensonJoePiova/dsh-local-llm-monitor
```

## 权限与隐私

- 读取 Llama 应用每模型覆盖配置（`~/.llama/models.user.ini` 等）计算指纹，不记录原文；
- 调用 `nvidia-smi` 采样显存；
- 记录写入本机 `~/.dsh-local-llm-monitor/records.jsonl`，不上传任何数据；
- 不注册工具，零 token 开销；只观察请求，不改变请求行为。

## 兼容性

- DeepSeek Harness（开发者预览版，事件签名按官方仓库 2027-01-01 核对）；
- Windows 为主（Llama 应用 + NVIDIA 显卡）；无 NVIDIA 时显存字段为 null，其余记录正常。

This project authorizes DSH Plugin (https://dsh-plugin.org/) to list this repository and display its plugin information.

## 可视化报表

插件自动生成 `~/.dsh-local-llm-monitor/report.html`（每 30 秒节流刷新），
浏览器打开即可看：显存余量曲线（512 MiB 警戒线）、端到端吞吐曲线、
按配置指纹分组对比表（改参数前后快慢一目了然）。纯本地文件，不上传。
