from pathlib import Path
import json,hashlib,csv,os
P=Path(__file__).resolve().parent;R=P.parent;D=P/'delivery';I=json.loads((P/'identity.json').read_text());failure=json.loads((P/'first-unexpected-failure.json').read_text());h=lambda p:hashlib.sha256(p.read_bytes()).hexdigest()
# This is an offline source/artifact diagnosis. It does not call LoadIndex again.
refs=[('source/evidence.cpp',[(45,66)]),('source/AnnService/inc/Core/SPANN/Index.h',[(450,470)]),('source/AnnService/src/Core/SPANN/SPANNIndex.cpp',[(380,425),(500,530),(560,588)]),('source/AnnService/inc/Core/SPANN/QueryRootCandidateCodec.h',[(348,364),(912,920)]),('source/AnnService/src/Core/VectorIndex.cpp',[(868,891)])]
ex=[]
for rel,ranges in refs:
 p=P/rel;ls=p.read_text().splitlines();ex.append('## '+str(p)+'\nSHA256 '+h(p)+'\n')
 for a,b in ranges:ex.append('```cpp\n'+'\n'.join(str(i)+': '+ls[i-1]for i in range(a,min(b,len(ls))+1))+'\n```\n')
(D/'failure-source-excerpts.md').write_text('# ART_bkt首个失败的源码依据\n\n'+'\n'.join(ex))
(D/'next-step.md').write_text('''# 下一步：仅方案，未执行

首次非预期失败后全序列已停止。本轮不改变已执行程序、原断言或运行参数，不清run.claim、不重复host-entry，不重启恢复。ART_bkt/case与recovery-case及所有原始记录保留。

## 首个失败性质

1. 外部控制器确认ART_bkt root2候选文件只写124/248字节；清单只有Bootstrap(root1)和Prepare(root2)，候选没有ManifestCommit；实际SIGKILL发给目标业务PID，wait=-9。
2. 新副本独立进程LoadIndex返回成功，load_ready root1。没有加载拒绝、崩溃或超时。
3. 新验证器强制`GetNumSamples()==N && GetQueryRootVisibilityCount()==N && GetQueryRootMetadataCount()==N`。root1 visibility工件的metadata路径长度和hash均为0，Decode不创建MetadataState，GetQueryRootMetadataCount对null返回0。它表示“根未绑定MetadataState”，不是全局metadata有0条。实际日志与legacy metadataIndex均为10000条。此处与测试把所有根都假定有versioned MetadataState的前置条件冲突。
4. 该联合断言之前没有逐项打印三个运行时getter，因此不能把源码推断冒充三项运行实测。工件/源码足以解释元数据条件必然不满足；完整内容扫描尚未开始，仍不能将该次恢复升格PASS。
5. InitializeQueryRoot、codec及VectorIndex的对应元数据装配顺序未被观测patch修改；不是本轮修改生产恢复逻辑造成的行为。没有重跑原库做动态前后对照，也不宣称任何新生产缺陷已被修复。

## 建议的最小设施修订（待另行授权一次运行机会）

- 保持count/metadata/visibility的正确性要求，不将期望10000改成0或跳过元数据核验。
- 在新fixture构造阶段，加载legacy10K母本后执行一次正常Checkpoint，使正式起点具有已提交、包含MetadataState的根；读回/解析metadata引用、数量、初始数据和文件身份后，再冻结为干净测试母本。
- 实验父根/候选根改为从该冻结母本实际记录，不再硬编码1/2。断言仍要求最新正确持久根、所有10000初始向量和测试更新一致。先静态核对此Checkpoint确实创建MetadataState，再准备新入口。
- 每次加载成功后先无条件记录samples、root visibility、root MetadataState是否存在、root metadata数量（未绑定时记not_bound）、legacy metadata数量以及根/父根；字段先保存后做原有检查，避免再次只得到联合断言名称。
- 不触碰正式生产库，不修改恢复/同步/确认协议；不在已失败副本上补跑。已通过positive/negative不重复，ART_bkt新fixture复验单独命名；剩余8个未执行场景独立续跑，必须再次准入。
- 目前约31.6GB可用，低于下一轮约32.953GB准入线；保留本次两个失败副本后仍需补空间。只能按既有授权核查冗余成功副本，不删除失败现场或降低30GB护栏。本轮没有为续跑清理其它资产。

新11场景业务机会已使用到首个失败并停止；本文件不是继续运行授权，也没有准备一个可自动绕过失败继续的入口。
''')
(D/'report.md').write_text('''# §984 统一根、恢复与安全回收补证：部分完成，首次非预期失败后停止

## 本轮结论

- **真实ANN绑定证据补齐到一个小型受控正/负对照**：正例2条目标查询，均有6层真实访问记录，1条跨越正常更新发布，非法绑定0、错误0；负例1条目标查询，在真实逐层发布第一步暂停期间执行，6层访问完整，检测1条不合法绑定查询（3756次非法访问事件），ANN错误0。每例另有1条验证查询，没有打开绑定采集，不冒称完整记录。
- **硬中断矩阵未闭合**：ART_bkt确认写入124/248字节、未持久commit、根未发布、未确认，控制器发送SIGKILL，实际wait=-9。独立恢复LoadIndex成功并选root1，但新验证器联合数量断言失败，exit2，无END，未进入完整内容扫描。其余5个硬中断场景未执行。
- **安全回收新测试未执行**：root-protection、lease-protection、reclaim-race均因首次失败停止，不能报当前观测构建PASS。§983的932真实R2/R4与R3替身证据单独保留，未混入新结果。
- **统一绘图准入尚不满足**：跨层绑定对照可以做受控小样本图/表；提交恢复完整验收表和当前构建回收事件图仍缺新数据。本轮暂不绘图。

## 执行身份与隔离

正式F934生产库未变，SHA256 `ef031cf2f071a448bb9e6f31847a30386fb0d5349e5612a08c7422e112f5eda1`。

独立观测库：`'''+I['observation_library']+'''`，SHA256 `'''+I['observation_library_SHA256']+'''`。

测试ELF：`'''+I['ELF']+'''`，SHA256 `'''+I['ELF_SHA256']+'''`。

211文件观测树由冻结210文件快照实拷贝后添加最小测试钩子，六个生产对象按原O3参数重编，测试驱动O1；完整argv、依赖、diff及SHA随包。无Git元数据，不编造提交。root对象新增只读地址访问器，不增加数据成员或vtable槽；正常路径钩子默认关闭；负例只在此测试ELF negative模式切入既有PublishComponentwiseForTesting，正式库不含改动。库身份不同，不能称“正式原产物同一SHA已跑矩阵”。

原Ubuntu实际运行前预检通过：运行用户hadoop、母本/输入身份、INI真实分支、读写/rename/unlink、ldd、strace、无冲突任务、容量和顶层退出传播。预检free33846337536B≥32952790016B；CPU0–5/600%、13GiB、swap0。父服务`spann-u1-core984-controller.service`；实际首次异常后controller exit1，host命令非零，没有假success。未重试，未继续8个剩余场景；本轮只有4个业务进程：正例0、负例0、捕获-9（预期）、恢复2（非预期）。

## ANN正/负例的真实数据

|模式|全部显式查询API|目标观测查询|6层完整目标记录|实际交叠目标查询|不一致目标查询|非法访问事件|错误|
|---|---:|---:|---:|---:|---:|---:|---:|
|统一发布positive|3|2|2|1|0|0|0|
|逐层发布negative|2|1|1|1|1|3756|0|

每组“全部API”包括额外1条稳定验证查询ID0；其绑定采集关闭，导出标not_collected，不能写成not_visited或补齐字段。原raw `target_found=0`是在没有指定目标VID参数的情况下生成，不代表新增向量漏检；验收使用完整内容验证及实际返回ID/距离检查，非这个未请求的字段。

六层与冻结实现一一对应：实际BKT evaluator导航对象、head→route容器、head→VID translation容器、posting metadata容器、BlockDelta route→physical-base映射root、visibility容器。FileIO物理页是下层全局映射，另外用原有PostingAccess记录真实base/page IDs，不称它也属于根内不可变对象。

检查器使用进程内合法根catalog的组件对象身份与实际访问对象比较，**没有比较六个代次数值是否全等**。正例合法root1和root2共享同一个导航Evaluator，均判合法；目录/映射各按其所持合法根解释。旧查询取得root1后暂停，正常追加发布root2（C3回调在其API期间），再继续旧查询读取并返回；新查询读root2。它是受控交叠，不是长时间随机并发统计。

负例在同一个真实追加候选完成持久commit后，测试分支逐层发布；第一步仍声明root1，持有未登记到合法root1绑定的中间组件对象。ANN在此停点实际完成导航和磁盘搜索。导航与存储映射共享对象仍判合法；routing、translation、posting metadata、visibility出现catalog实例不匹配，累计3756个访问事件，属于**1条查询**。部分中间容器是旧状态的拷贝，字节可能相同；结论是未授权根绑定检测，不宣称每一层值都错、返回错误数据或性能变坏。所有查询返回ID及距离与同一实际向量集合一致，原始结果、地址、键、时间和事件可追溯。

共有11656条实际绑定回调记录；query-bindings.csv另含12条验证查询层字段not_collected占位，不能把11668行当查询数或实际访问总数。地址只在同一native_pid+case内比较，绝不跨进程比较。

正例/负例最终发布root2后，分别完整核验10000个初始向量+1个更新：1989/1989当前root route全部读取、所有base校验、所有物理base/delta记录计入、head和posting联合覆盖10001个VID，所有可见记录的VID/version/content hash匹配；正常关闭、END、exit0。它们不是硬中断恢复结果，也不是100K负载或召回性能测量。

## 首个失败：ART_bkt恢复设施前提失配

1. 控制器读stop.json，确认实际业务PID58861、候选root2、当前root1；候选bkt文件124/248字节。QMR2只有合法Bootstrap(root1)和Prepare(root2)，无ManifestCommit。发送SIGKILL且wait=-9；没有正常关闭或析构替代中断。
2. 恢复使用新的独立copy和进程58875，INI路径明确。LoadIndex返回Success，事件`load_ready root=1`。首条失败是`count/metadata/visibility`，实际恢复exit2、无END、无content-validation.csv；不是LoadIndex拒绝、SIGSEGV或超时。
3. 只读解析原捕获和恢复copy的root1 visibility：N10000，metadata引用路径长度0/hash0。该bootstrap根没有绑定MetadataState。Decode对空路径不创建MetadataState；GetQueryRootMetadataCount对null返回0。这表示**根未绑定MetadataState**，不是metadata有0条。stdout同时记录legacy metadata加载10000，原metadataIndex/DeletedIDs头也均10000。
4. 适配器要求所有根GetQueryRootMetadataCount都等于N，没有区分legacy bootstrap的缺省绑定。这是能够由原工件与未改源码解释的设施前置条件失配。三个运行时getter没有在联合断言前逐项打印，因此报告不伪装为三项直接运行读数。元数据绑定状态缺省与条数为0必须分开。
5. 已选旧根符合该停点的持久决策，但完整10000内容/可见性扫描未执行，**该例仍保留FAIL，不能因为根选对就改PASS**。未发现恢复数据丢失的直接证据，也没有宣布生产实现已无问题；本轮不改断言、不清状态、不重跑。

源码/工件分析见first-failure-artifact-analysis.json与failure-source-excerpts.md；捕获、恢复副本及全部68个文件SHA/inode列表保留，未删任何失败文件或.split_staging。

## 回收与历史证据边界

本轮3项新回收测试NOT_RUN。historical983-reclamation-events.csv保留932 R2/R4的真实FileIO读/实际key移除，以及R3 bool删除替身的锁协议证据，不能把它们标成新观测库通过。历史R4刻意保留token、原ANN已返回后发另一笔helper I/O，仍不能画成自然生产单笔ANN先放根再结束I/O。

计划的reclaim-race是正常Checkpoint下实际FileIO删除前暂停，记录晚登记函数进入、锁获取、remove成功和tombstone拒绝；它未运行，因此没有这些新事件，也没有根/lease/删除/返还填0。活动key移除、物理文件unlink和文件系统空间返还是三种不同结论，后两项继续未知。

## 覆盖、未覆盖与继续条件

- 当前只完成bkt工件内部写中断捕获；block_delta工件内部、C1–C4全部未执行。metadata数据文件、BKT实际目录文件、物理base页、legacy日志、清单record内部等实质不同写入路径也未在本轮中断，不能称任意写入点覆盖。
- 需要的最小设施处理：新fixture准备阶段正常Checkpoint使初态形成有MetadataState的持久根；先验证引用/数量/初始内容再冻结，并动态记录父根/候选根。保留原断言的严格数量要求，不改成观察到的0、不跳过元数据验证。加载后先记录各项读数和绑定状态，避免再次只打印联合失败名称。只提出方案，尚未实施。
- 已通过的正/负例不重跑；失败ART_bkt若另行批准新机会须使用新命名fixture/case；其余8项没有执行，不自动接着跑。本host-entry/run.claim已使用，不得重跑。
- 宿主收尾空间读数31665582080B仍高于30GB护栏，但比下一轮32952790016B准入少1287207936B（尚未计后续打包增量）。保留两个失败展开副本，不能删现场或降低护栏；本轮没有继续清理其它资产。

## 统一交付与绘图准入

|材料|本轮状态|
|---|---|
|提交/恢复正确性完整表|未具备；1个捕获成功但恢复验收FAIL，5个未执行；历史表单独附上|
|真实ANN跨层绑定对照图/表|具备受控小样本数据：正例2、负例1完整目标记录；另2条验证查询未采集绑定|
|当前构建根引用—读保护—回收事件顺序图|未具备；3项未运行；历史932事件只可带版本引用|

本轮不绘图。交付所需10文件及真实查询结果、物理页访问、合法根catalog、发布事件、完整向量内容核验原始数据、失败现场SHA清单、构建/代码diff及原生收据。空项附原因，不填0，不拼接历史PASS与新FAIL，不以图形补齐。
''')
(D/'CSV-README.md').write_text('''# 数据口径

- query-bindings.csv：11656条真实解引用callback记录+12条ID0验证查询的not_collected占位；不是11668条查询。monotonic_ns为纳秒，access_index为按原回调行顺序的离线序号；无人工时间补齐。
- 实际目标查询为positive的1/2和negative的11，均真实ANN。ID0是额外稳定验证ANN，实际执行但未开启绑定采集；不填成六层完整或“未访问”。所有ID均以case_id+native_pid+query_id限定。
- 六层对象身份来自真实使用对象；合法绑定比较本进程合法根catalog。不能跨进程比较指针，也不比较层数字是否全相同。中间容器拷贝的字节可相同，实例不匹配表示不是该合法根登记的对象，不能据此声称返回错误内容。
- physical-accesses.csv记录全局FileIO的base/page信息，不将全局物理页表当成QueryRoot的不可变组件。
- query-results.csv的match是驱动在原始float数值上与精确距离比较的结果；reported_distance沿原ofstream默认精度，可能以6位有效数字显示，不能仅按打印舍入值复算match。原始输入和代码可重算精确距离。
- 原queries.csv target_found为0是调用未指定targetVID=-1的字段，不用于漏检验收。完整内容验收采用所有VID及每条物理记录的hash和可见性、head/route覆盖。
- crash-recovery-cases.csv将捕获成功与恢复验收分列。NOT_RUN处观测值空；ART_bkt完整内容NOT_REACHED，不能填0个已验证向量冒充实际扫过空库。
- recovery-content-validation.csv中positive/negative为正常发布后的全内容验证，不是独立恢复通过。ART_bkt加载成功/root1是直接事件；MetadataState未绑定来自工件+源码，运行时各getter未单独打印，不把它们补成实测计数。
- reclamation-events.csv仅列本轮未执行状态，历史983 CSV另附，不能混成新观测构建通过。物理文件删除/FS返还未知，不填0。
''')
(D/'run-identity.json').write_text(json.dumps({'pre_run_sealed_identity':str(P/'identity.json'),'ELF_SHA256':I['ELF_SHA256'],'observation_library_SHA256':I['observation_library_SHA256'],'frozen_production_library_SHA256':I['production_frozen_library_SHA256'],'observed_execution':{'passed_scenarios':2,'failed_scenarios':1,'not_run_scenarios':8,'native_processes_launched':4,'controller_exit':1,'original_library_unchanged':True},'identity_json_business_runs0_is_pre_run_record_not_current_status':True},indent=2)+'\n')
print('partial delivery report written; no rerun')
