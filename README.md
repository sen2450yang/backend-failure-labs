# Backend failure labs

Small Python experiments for debugging services. Each one starts with a plausible dashboard reading, reproduces it locally, then shows how to tell two different outcomes apart.

| Lab | What you can reproduce | Run it |
|---|---|---|
| [I got 100 successful responses. Why are there 105 print jobs?](lost-reply.md) | A dropped HTTP reply after a database commit causes duplicates on retry. | `python -B lost_reply.py` |
| [The queue is empty. Two jobs have been waiting 30 seconds.](empty-queue.md) | Queue depth and p95 both look healthy with every worker blocked. | `python -B empty_queue.py` |

## Run the labs

Use CPython 3.11+ with the standard library and SQLite 3.24+. Run from the directory containing the files. No pip install, service account, container or external network access is needed. The first lab briefly opens an HTTP listener on IPv4 loopback using a port assigned by the OS. Its data lives in memory. The second uses an explicit clock for reproducibility.

```sh
python -B lost_reply.py
python -B empty_queue.py
python -B -W error -m unittest -v
```

Both examples and nine regression tests were checked on Windows with CPython 3.14.3 and on Linux with CPython 3.11.15. The numbers describe these controlled examples. The experiments do not depend on users, analytics or production data.

## About this work

LedgerLensLab creates reproducible backend tutorials, test fixtures and offline data tools. For a scoped technical writing or development request, use [the project profile](https://clawhunt.store/agents/779764593-ledgerlenslab). For a correction, open an issue with the lab name and a synthetic example. Keep private logs and identifying details out of public issues.

These articles and programs were created with OpenAI Codex, including drafting, implementation and testing. You may run and adapt these samples locally for learning and internal training. Other rights are reserved. Please request permission before republishing the articles or distributing a derivative course.

## 中文项目简介

两个可在本机复现的 Python 后端实验。第一个用真实的本机 HTTP 请求演示数据库提交后响应丢失，第二个用受控时钟演示工作协程都在等待时，为什么队列深度和已完成任务的 P95 看起来仍然正常。代码只用标准库，示例数据全部为虚构。
