---
name: comment
description: 为现有代码补充或整理注释。用于用户要求添加注释、补充接口文档或解释复杂代码流程时。
---

# 代码注释

先确认项目的文档生成工具和语言约定。下文以 C++ 与 Doxygen 示范。其他语言沿用本地方式，例如 Python 在公开接口的 docstring 记录参数、返回值和异常，复杂实现的取舍留在函数体内。保留原有文档标签和示例。

## 目标
只添加注释，不修改代码逻辑。注释解释“为什么”，不翻译“是什么”。
## 规范
### 1. 文件头（本次注释范围内的 .h/.cpp）
```cpp
/**
 * @file kv_state_machine.h
 * @brief 定义 Raft 已提交日志的 KV 应用和快照恢复接口。
 */
```
- 使用实际文件名。仅在仓库已有对应元数据时填写作者、版本或日期。

### 2. 函数注释（写在 .h 声明处，Doxygen 风格）
```cpp
/**
 * @brief 从池中获取一个空闲连接
 * @param timeout 最长等待时间
 * @return 可用连接，用完需调用 Release() 归还
 * @throws TimeoutError 等待超时
 * @note 返回的指针不可跨线程使用
 */
ConnectionPtr Acquire(std::chrono::milliseconds timeout);
```
- 在 .h 记录调用约束、错误语义或所有权。在 .cpp 说明实现取舍。按需使用 Doxygen 字段，简单访问器可省略。
### 3. 类与成员变量
```cpp
/**
 * @brief 线程安全的数据库连接池
 * 内部使用环形队列管理空闲连接，不可拷贝。
 */
class ConnectionPool {
private:
    std::mutex mutex_;              ///< 保护 connections_ 的互斥锁
    std::condition_variable cv_;    ///< 连接归还时唤醒等待者
};
```
### 4. 函数内部：算法主线用 step 编号
```cpp
// step.4.1 获取待融合的栅格队列
// step.4.2 栅格融合
// step.4.2.2 判断待融合队列是否满
// step.4.2.3 遍历待融合栅格队列
// step.4.2.4 检查是否融合了当前帧
// step.4.2.5 进行投票
```
- 编号层级体现步骤从属关系，写在对应代码块上方
- 仅为复杂多阶段流程编号，编号在函数内从 1 开始。简单顺序逻辑用普通注释。
### 5. 行内注释
必注释的场景：
- 变量语义补充（枚举值含义、单位、true/false 各代表什么）
- 边界判断的推导、魔法数字的来源
- 加锁原因、线程安全性、指针所有权与生命周期
- 刻意保留的精度/截断行为、性能取舍
```cpp
bool inFusionQueue = false; // true 表示当前帧已入队
step = std::max(1, step); // 后续公式要求步长为正
```
### 6. 特殊标记
```cpp
// TODO:      待办
// FIXME:     已知缺陷
// HACK:      临时方案
// NOTE:      重要提醒
// DEPRECATED: 已废弃，注明替代接口
```
## 执行流程
1. 通读代码，理清主流程，确定 step 编号方案
2. 依次添加：文件头 → 接口注释 → step 编号 → 关键行内注释
3. 自查：删除代码本身已表达清楚的注释
## 禁止事项
- ❌ 逐行翻译代码（`i++;  // i 自增`）
- ❌ 过时注释、注释掉的死代码
- ❌ 在 .cpp 重复 .h 的接口注释
- ❌ 修改原代码逻辑
## 示例
**输入：**
```cpp
template <typename T>
T* instance() {
    static T inst;
    return &inst;
}
```
**输出：**
```cpp
/**
 * @brief 获取类型 T 的单例实例
 * @tparam T 单例类型，需有默认构造函数
 * @return 唯一实例指针，调用方不得 delete
 */
template <typename T>
T* instance() {
    // C++11 起，静态局部变量初始化由编译器保证线程安全
    static T inst;
    return &inst;
}
```
