# U1/UR论文完整源代码包

U1/为完整项目代码、构建结构、测试、Python包装和zstd源码，以F934论文生产快照覆盖主算法文件。experiments/保存4.3.1、4.4、4.5.1、4.5.2与已有正式实验入口；不同实验的独立观测库/负例代码分别保留，禁止把4.5.2逐层发布负例当成正式实现。baselines/附OdinANN缓存修复源码及DGAI映射修复源码快照；其历史不同实验参数/版本以原记录为准，不声称单一快照等于所有历史运行。

无数据集、查询、真值、索引、测量数据、运行日志、收据、ELF、静态库或编译对象。source_manifest.json为纯代码来源与SHA，不是测量数据。

Linux构建依赖：CMake、GCC/G++（C++17/OpenMP）、Boost system/thread/serialization/wserialization/regex/filesystem开发包、TBB开发包、libaio开发包、NUMA开发包、OpenSSL开发包、Python。执行bash build.sh构建FILEIO/libaio方向；GPU/SPDK/RocksDB/io_uring是其他可选后端，未携带其预编译依赖。支持模块为历史真实smallcp_observe_read实现，不是空函数；仅新增其CMake链接集成，不更改提交协议。

本次为源码提取，未启动实验；未宣称已在全新机器从零构建验收。各实验历史编译命令和入口包含原机器绝对路径及缺省外部输入位置，移机须将路径指向解压项目及自备输入，并重新完成相应构建和资源预检，不能直接盲跑历史宿主入口。固定完整运行仍需已有数据/母本，本包按要求不包含它们。4.5.1/4.5.2真实测量用的生产库、独立观测修复关系保留于各自源码和diff中；主U1树与独立测试树不强行合并。

检查SHA：sha256sum -c SHA256SUMS。程序与测试源码来自保留目录，原件未修改。
