# 扩展的头文件与静态库必须来自同一次构建，不能与原版 NuRaft 混用。
function(statekv_prepare_nuraft output)
    set(src "${PROJECT_SOURCE_DIR}/third_party/NuRaft-3.0.0")
    set(patches "${PROJECT_SOURCE_DIR}/patches")
    if(NOT EXISTS "${src}/CMakeLists.txt")
        message(FATAL_ERROR "Place NuRaft 3.0.0 sources in ${src} or use -DSTATEKV_BATCH_APPLY=OFF with the original installation")
    endif()
    file(GLOB_RECURSE inputs CONFIGURE_DEPENDS
         "${src}/src/*" "${src}/include/*" "${src}/cmake/*" "${patches}/*.patch" "${patches}/*.hxx")
    list(APPEND inputs "${src}/CMakeLists.txt" "${src}/NuRaftConfig.cmake.in" "${patches}/build_apply.sh")
    set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS ${inputs})
    set(key "${CMAKE_CXX_COMPILER};${CMAKE_CXX_COMPILER_VERSION};${CMAKE_SYSTEM_PROCESSOR}")
    foreach(input IN LISTS inputs)
        file(SHA256 "${input}" digest)
        file(RELATIVE_PATH name "${PROJECT_SOURCE_DIR}" "${input}")
        string(APPEND key ";${name}=${digest}")
    endforeach()
    string(SHA256 hash "${key}")
    set(prefix "${STATEKV_DEPS}/nuraft-${hash}")
    # 各预设共用同一份 Release 依赖。中途退出时不留下成功标记。
    file(LOCK "${prefix}.lock" GUARD FUNCTION)
    if(NOT EXISTS "${prefix}/.ready" OR NOT EXISTS "${prefix}/lib/libnuraft.a"
       OR NOT EXISTS "${prefix}/lib/cmake/NuRaft/NuRaftConfig.cmake"
       OR NOT EXISTS "${prefix}/include/libnuraft/follower_batch.hxx")
        file(REMOVE "${prefix}/.ready")
        message(STATUS "Building StateKV NuRaft extensions from ${src}")
        execute_process(COMMAND "${CMAKE_COMMAND}" -E env "CXX=${CMAKE_CXX_COMPILER}"
                        bash "${patches}/build_apply.sh" "${prefix}" "${CMAKE_COMMAND}"
                        COMMAND_ERROR_IS_FATAL ANY)
        file(TOUCH "${prefix}/.ready")
    endif()
    set(${output} "${prefix}" PARENT_SCOPE)
endfunction()
