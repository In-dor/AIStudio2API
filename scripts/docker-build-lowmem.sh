#!/usr/bin/env bash
# ==============================================================================
# AIStudio2API 低内存友好一键构建与部署脚本
#
# 支持三种模式：
#   1. --local（默认）  : 本地低内存串行源码构建（runtime -> web/复用 -> build）
#   2. --from-ghcr     : 零本地编译，直接从 GHCR 拉取 CI 预构建镜像
#   3. --from-release  : 零本地编译备选，下载 GitHub Release 二进制并打包镜像
#
# 可选搭配 --deploy 完成 Docker Compose 重建、/health 探活与旧镜像安全清理
# （严禁执行 docker builder prune，始终保留 BuildKit 构建缓存）。
# ==============================================================================

set -euo pipefail

# ------------------------------------------------------------------------------
# 路径与默认参数（部分支持环境变量覆盖）
# ------------------------------------------------------------------------------
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="${REPO_DIR:-$(cd -- "${SCRIPT_DIR}/.." && pwd)}"

MODE="local"
MODE_EXPLICIT=false
SLIM="${SLIM:-false}"
WEB_MODE="${WEB_MODE:-auto}" # auto | reuse | build
DRY_RUN=false
DEPLOY=false

IMAGE="${IMAGE:-aistudio2api:latest}"
EXPLICIT_VERSION=""
RESOLVED_VERSION=""
VERSION_SOURCE=""

# Go / CGO 低内存编译参数
GO_BUILD_P="${GO_BUILD_P:-2}"
GOGC="${GOGC:-50}"
GOMEMLIMIT="${GOMEMLIMIT:-1536MiB}"
CGO_CFLAGS="${CGO_CFLAGS:--O2}"
CGO_CXXFLAGS="${CGO_CXXFLAGS:--O2}"

# Web 阶段低内存构建参数
NODE_OPTIONS="${NODE_OPTIONS:---max-old-space-size=1536}"
RAYON_NUM_THREADS="${RAYON_NUM_THREADS:-2}"
TOKIO_WORKER_THREADS="${TOKIO_WORKER_THREADS:-2}"
UV_THREADPOOL_SIZE="${UV_THREADPOOL_SIZE:-2}"
MIMALLOC_PURGE_DELAY="${MIMALLOC_PURGE_DELAY:-0}"

# Buildx / 容器运行时可选参数
BUILDER="${DOCKER_BUILDER:-}"
CGROUP_PARENT="${CGROUP_PARENT:-}"
PROGRESS="${BUILDKIT_PROGRESS:-}"

# GHCR / GitHub Release 参数
GHCR_REPO="${GHCR_REPO:-ghcr.io/in-dor/aistudio2api}"
GH_REPO="${GH_REPO:-In-dor/AIStudio2API}"
ARCH_OVERRIDE=""

# 部署与健康检查参数（留空时在解析参数后按仓库目录与 Compose 端口映射自动探测）
COMPOSE_FILE="${COMPOSE_FILE:-}"
HEALTH_URL="${HEALTH_URL:-}"
HEALTH_TIMEOUT="${HEALTH_TIMEOUT:-30}"

# 内存告警阈值（MiB）
MEM_WARN_THRESHOLD_MIB=3500

# 运行态变量
OLD_IMAGE_ID=""
NEW_IMAGE_ID=""
TMP_WORK_DIR=""
WEB_STRATEGY_RESOLVED=""
WEB_DECISION_REASON=""
DOCKER_COMMON_ARGS=()

# ------------------------------------------------------------------------------
# 终端着色与日志函数
# ------------------------------------------------------------------------------
if [[ -t 1 && -z "${NO_COLOR:-}" ]]; then
    C_RESET=$'\033[0m'
    C_BOLD=$'\033[1m'
    C_CYAN=$'\033[36m'
    C_GREEN=$'\033[32m'
    C_YELLOW=$'\033[33m'
    C_RED=$'\033[31m'
    C_BLUE=$'\033[34m'
else
    C_RESET=""
    C_BOLD=""
    C_CYAN=""
    C_GREEN=""
    C_YELLOW=""
    C_RED=""
    C_BLUE=""
fi

log_info() {
    printf '%s[INFO]%s %s\n' "${C_BLUE}" "${C_RESET}" "$*"
}

log_step() {
    printf '\n%s%s==> %s%s\n' "${C_BOLD}" "${C_CYAN}" "$*" "${C_RESET}"
}

log_ok() {
    printf '%s[OK]%s %s\n' "${C_GREEN}" "${C_RESET}" "$*"
}

log_warn() {
    printf '%s[WARN]%s %s\n' "${C_YELLOW}" "${C_RESET}" "$*" >&2
}

log_err() {
    printf '%s[ERROR]%s %s\n' "${C_RED}" "${C_RESET}" "$*" >&2
}

die() {
    log_err "$*"
    exit 1
}

# ------------------------------------------------------------------------------
# 退出清理钩子（确保临时目录无条件清理，绝不污染代码仓库）
# ------------------------------------------------------------------------------
cleanup() {
    if [[ -n "${TMP_WORK_DIR}" && -d "${TMP_WORK_DIR}" ]]; then
        rm -rf -- "${TMP_WORK_DIR}"
        TMP_WORK_DIR=""
    fi
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# ------------------------------------------------------------------------------
# 帮助文档
# ------------------------------------------------------------------------------
usage() {
    cat <<EOF
AIStudio2API 低内存友好一键构建与部署脚本

用法:
  $(basename -- "$0") [模式] [选项]

构建/获取模式（三选一，默认 --local）:
  --local                     本地低内存串行源码构建（默认模式）
  --from-ghcr                 零本地编译：从 GHCR 拉取 CI 预构建镜像
  --from-release              零本地编译备选：下载 GitHub Release 二进制并本地打包

通用选项:
  -t, --image <name:tag>      目标本地镜像名与标签（默认: ${IMAGE}）
  --slim                      构建/拉取 Alpine 精简版镜像（runtime-slim/slim/release-slim）
  --version <ver>             显式指定版本号（例如 v0.4.2）
                              - --local / --from-release 自动探测顺序:
                                --version > git 精确 tag > Dockerfile ARG VERSION > dev
                              - --from-ghcr 未指定时默认拉取 :latest（--slim 为 :slim）；
                                指定后拉取 :<ver>（--slim 为 :<ver>-slim）
  --dry-run                   仅打印将执行的完整命令与决策逻辑，不实际执行变更命令
  -h, --help                  显示本帮助信息

本地编译调优选项（--local）:
  --web=<auto|reuse|build>    前端处理策略（默认: auto）
                              - auto  : 检查 internal/webui/dist/index.html 是否比 web 核心源码更新；
                                        新鲜则通过 --build-context web-assets 复用，跳过 node:24；
                                        缺失或过期则串行预热 --target web
                              - reuse : 强制复用宿主机 internal/webui/dist（缺失则报错退出）
                              - build : 强制在容器内串行构建 --target web
  --go-p <N>                  Go 编译并发度 GO_BUILD_P（同时约束 go build -p、GOMAXPROCS 与 zig/ld.lld CPU 亲和性线程数，默认: ${GO_BUILD_P}）
  --gogc <N|off>              Go 构建期 GOGC（默认: ${GOGC}）
  --gomemlimit <size>         Go 构建期 GOMEMLIMIT（默认: ${GOMEMLIMIT}）
  --cgo-cflags <flags>        CGO_CFLAGS（默认: ${CGO_CFLAGS}）
  --cgo-cxxflags <flags>      CGO_CXXFLAGS（默认: ${CGO_CXXFLAGS}）
  --node-options <opts>       web 阶段 NODE_OPTIONS（默认: ${NODE_OPTIONS}）
  --rayon-threads <N>         web 阶段 RAYON_NUM_THREADS（默认: ${RAYON_NUM_THREADS}）
  --tokio-threads <N>         web 阶段 TOKIO_WORKER_THREADS（默认: ${TOKIO_WORKER_THREADS}）
  --uv-threads <N>            web 阶段 UV_THREADPOOL_SIZE（默认: ${UV_THREADPOOL_SIZE}）
  --mimalloc-purge-delay <N>  web 阶段 MIMALLOC_PURGE_DELAY（默认: ${MIMALLOC_PURGE_DELAY}）
  --builder <name>            透传 docker build --builder <name>
  --cgroup-parent <slice>     透传 docker build --cgroup-parent <slice>
  --progress <mode>           透传 docker build --progress <auto|plain|tty>

GHCR / Release 选项:
  --ghcr-repo <repo>          GHCR 镜像仓库（默认: ${GHCR_REPO}）
  --gh-repo <owner/repo>      GitHub Release 仓库（默认: ${GH_REPO}）
  --arch <amd64|arm64>        指定 --from-release 目标架构（默认自动检测本机架构）

一键部署与清理选项:
  --deploy                    构建/拉取完成后自动重启 Compose、等待健康检查并清理旧镜像
                              （仅当旧镜像 ID 与新镜像 ID 不同时清理；绝不执行 docker builder prune）
  --compose-file <path>       docker compose 文件路径
                              （默认自动探测：若仓库目录以 -src 结尾且同级去掉 -src 目录下存在
                              docker-compose.yml 则使用该文件，否则使用 <REPO_DIR>/docker-compose.yml；
                              可用 COMPOSE_FILE 环境变量覆盖）
  --health-url <url>          健康检查 URL
                              （默认自动探测：解析 --compose-file 中映射到容器 2048 端口的宿主机端口
                              并拼接 http://127.0.0.1:<port>/health，未命中时回退
                              http://127.0.0.1:2048/health；可用 HEALTH_URL 环境变量覆盖）
  --health-timeout <sec>      健康检查超时秒数（默认: ${HEALTH_TIMEOUT}）

常用示例:
  1) 默认低内存串行源码构建（自动复用新鲜的宿主机前端产物）:
     ./scripts/docker-build-lowmem.sh

  2) 极低内存保守构建并自动部署:
     ./scripts/docker-build-lowmem.sh --go-p 1 --gomemlimit 1024MiB --deploy

  3) 强制容器内串行重编前端并部署（先 --dry-run 预演）:
     ./scripts/docker-build-lowmem.sh --local --web=build --deploy --dry-run

  4) 零本地编译：直接从 GHCR 拉取最新镜像并一键部署:
     ./scripts/docker-build-lowmem.sh --from-ghcr --deploy

  5) 零本地编译：拉取指定版本精简版镜像:
     ./scripts/docker-build-lowmem.sh --from-ghcr --version v0.4.2 --slim

  6) 零本地编译备选：从 GitHub Release 下载二进制并本地打包:
     ./scripts/docker-build-lowmem.sh --from-release --version v0.4.2 --deploy
EOF
}

# ------------------------------------------------------------------------------
# 参数校验与命令执行辅助函数
# ------------------------------------------------------------------------------
set_mode() {
    local new_mode="$1"
    if [[ "${MODE_EXPLICIT}" == true && "${MODE}" != "${new_mode}" ]]; then
        die "构建模式冲突：不能同时指定 --${MODE} 与 --${new_mode}"
    fi
    MODE="${new_mode}"
    MODE_EXPLICIT=true
}

require_value() {
    local opt="$1"
    local argc="$2"
    if [[ "${argc}" -lt 2 ]]; then
        die "参数 ${opt} 缺少必需的值"
    fi
}

validate_positive_int() {
    local name="$1"
    local val="$2"
    if [[ ! "${val}" =~ ^[1-9][0-9]*$ ]]; then
        die "参数 ${name} 必须为正整数，当前值: ${val}"
    fi
}

format_cmd() {
    local out=""
    local arg
    for arg in "$@"; do
        out+="$(printf '%q ' "${arg}")"
    done
    printf '%s' "${out% }"
}

run_cmd() {
    if [[ "${DRY_RUN}" == true ]]; then
        printf '%s[DRY-RUN]%s %s\n' "${C_YELLOW}" "${C_RESET}" "$(format_cmd "$@")"
        return 0
    fi
    log_info "执行: $(format_cmd "$@")"
    "$@"
}

require_cmd() {
    local cmd="$1"
    if ! command -v "${cmd}" >/dev/null 2>&1; then
        if [[ "${DRY_RUN}" == true ]]; then
            log_warn "当前环境未检测到命令 '${cmd}'（dry-run 模式继续演示）"
            return 0
        fi
        die "未找到必需命令 '${cmd}'，请先安装并确认其在 PATH 中"
    fi
}

# ------------------------------------------------------------------------------
# CLI 参数解析（兼容 --opt val 与 --opt=val）
# ------------------------------------------------------------------------------
parse_args() {
    while [[ $# -gt 0 ]]; do
        case "$1" in
            --local)
                set_mode "local"
                shift
                ;;
            --from-ghcr)
                set_mode "from-ghcr"
                shift
                ;;
            --from-release)
                set_mode "from-release"
                shift
                ;;
            --slim)
                SLIM=true
                shift
                ;;
            --no-slim)
                SLIM=false
                shift
                ;;
            --deploy)
                DEPLOY=true
                shift
                ;;
            --dry-run)
                DRY_RUN=true
                shift
                ;;
            --web=*)
                WEB_MODE="${1#*=}"
                shift
                ;;
            --web)
                require_value "$1" "$#"
                WEB_MODE="$2"
                shift 2
                ;;
            -t|--image)
                require_value "$1" "$#"
                IMAGE="$2"
                shift 2
                ;;
            --image=*)
                IMAGE="${1#*=}"
                shift
                ;;
            --version)
                require_value "$1" "$#"
                EXPLICIT_VERSION="$2"
                shift 2
                ;;
            --version=*)
                EXPLICIT_VERSION="${1#*=}"
                shift
                ;;
            --go-p)
                require_value "$1" "$#"
                GO_BUILD_P="$2"
                shift 2
                ;;
            --go-p=*)
                GO_BUILD_P="${1#*=}"
                shift
                ;;
            --gogc)
                require_value "$1" "$#"
                GOGC="$2"
                shift 2
                ;;
            --gogc=*)
                GOGC="${1#*=}"
                shift
                ;;
            --gomemlimit)
                require_value "$1" "$#"
                GOMEMLIMIT="$2"
                shift 2
                ;;
            --gomemlimit=*)
                GOMEMLIMIT="${1#*=}"
                shift
                ;;
            --cgo-cflags)
                require_value "$1" "$#"
                CGO_CFLAGS="$2"
                shift 2
                ;;
            --cgo-cflags=*)
                CGO_CFLAGS="${1#*=}"
                shift
                ;;
            --cgo-cxxflags)
                require_value "$1" "$#"
                CGO_CXXFLAGS="$2"
                shift 2
                ;;
            --cgo-cxxflags=*)
                CGO_CXXFLAGS="${1#*=}"
                shift
                ;;
            --node-options)
                require_value "$1" "$#"
                NODE_OPTIONS="$2"
                shift 2
                ;;
            --node-options=*)
                NODE_OPTIONS="${1#*=}"
                shift
                ;;
            --rayon-threads)
                require_value "$1" "$#"
                RAYON_NUM_THREADS="$2"
                shift 2
                ;;
            --rayon-threads=*)
                RAYON_NUM_THREADS="${1#*=}"
                shift
                ;;
            --tokio-threads)
                require_value "$1" "$#"
                TOKIO_WORKER_THREADS="$2"
                shift 2
                ;;
            --tokio-threads=*)
                TOKIO_WORKER_THREADS="${1#*=}"
                shift
                ;;
            --uv-threads)
                require_value "$1" "$#"
                UV_THREADPOOL_SIZE="$2"
                shift 2
                ;;
            --uv-threads=*)
                UV_THREADPOOL_SIZE="${1#*=}"
                shift
                ;;
            --mimalloc-purge-delay)
                require_value "$1" "$#"
                MIMALLOC_PURGE_DELAY="$2"
                shift 2
                ;;
            --mimalloc-purge-delay=*)
                MIMALLOC_PURGE_DELAY="${1#*=}"
                shift
                ;;
            --builder)
                require_value "$1" "$#"
                BUILDER="$2"
                shift 2
                ;;
            --builder=*)
                BUILDER="${1#*=}"
                shift
                ;;
            --cgroup-parent)
                require_value "$1" "$#"
                CGROUP_PARENT="$2"
                shift 2
                ;;
            --cgroup-parent=*)
                CGROUP_PARENT="${1#*=}"
                shift
                ;;
            --progress)
                require_value "$1" "$#"
                PROGRESS="$2"
                shift 2
                ;;
            --progress=*)
                PROGRESS="${1#*=}"
                shift
                ;;
            --ghcr-repo)
                require_value "$1" "$#"
                GHCR_REPO="$2"
                shift 2
                ;;
            --ghcr-repo=*)
                GHCR_REPO="${1#*=}"
                shift
                ;;
            --gh-repo)
                require_value "$1" "$#"
                GH_REPO="$2"
                shift 2
                ;;
            --gh-repo=*)
                GH_REPO="${1#*=}"
                shift
                ;;
            --arch)
                require_value "$1" "$#"
                ARCH_OVERRIDE="$2"
                shift 2
                ;;
            --arch=*)
                ARCH_OVERRIDE="${1#*=}"
                shift
                ;;
            --compose-file)
                require_value "$1" "$#"
                COMPOSE_FILE="$2"
                shift 2
                ;;
            --compose-file=*)
                COMPOSE_FILE="${1#*=}"
                shift
                ;;
            --health-url)
                require_value "$1" "$#"
                HEALTH_URL="$2"
                shift 2
                ;;
            --health-url=*)
                HEALTH_URL="${1#*=}"
                shift
                ;;
            --health-timeout)
                require_value "$1" "$#"
                HEALTH_TIMEOUT="$2"
                shift 2
                ;;
            --health-timeout=*)
                HEALTH_TIMEOUT="${1#*=}"
                shift
                ;;
            -h|--help)
                usage
                exit 0
                ;;
            *)
                die "未知参数: $1（运行 '$(basename -- "$0") --help' 查看帮助）"
                ;;
        esac
    done

    # 基础合法性校验
    case "${WEB_MODE}" in
        auto|reuse|build) ;;
        *) die "无效的 --web 值: '${WEB_MODE}'（仅支持 auto | reuse | build）" ;;
    esac

    if [[ "${SLIM}" != true && "${SLIM}" != false ]]; then
        die "无效的 SLIM 值: '${SLIM}'（仅支持 true | false）"
    fi

    if [[ -z "${IMAGE}" ]]; then
        die "--image 不能为空"
    fi

    validate_positive_int "--go-p" "${GO_BUILD_P}"
    validate_positive_int "--rayon-threads" "${RAYON_NUM_THREADS}"
    validate_positive_int "--tokio-threads" "${TOKIO_WORKER_THREADS}"
    validate_positive_int "--uv-threads" "${UV_THREADPOOL_SIZE}"
    validate_positive_int "--health-timeout" "${HEALTH_TIMEOUT}"

    if [[ ! "${GOGC}" =~ ^(off|[1-9][0-9]*)$ ]]; then
        die "参数 --gogc 必须为正整数或 'off'，当前值: ${GOGC}"
    fi

    if [[ ! "${MIMALLOC_PURGE_DELAY}" =~ ^(-1|[0-9]+)$ ]]; then
        die "参数 --mimalloc-purge-delay 必须为非负整数或 -1，当前值: ${MIMALLOC_PURGE_DELAY}"
    fi

    if [[ -n "${ARCH_OVERRIDE}" && "${ARCH_OVERRIDE}" != "amd64" && "${ARCH_OVERRIDE}" != "arm64" ]]; then
        die "参数 --arch 仅支持 amd64 或 arm64，当前值: ${ARCH_OVERRIDE}"
    fi

    resolve_deploy_defaults
}

# ------------------------------------------------------------------------------
# Compose 文件与健康检查地址自动探测（CLI / 环境变量优先）
# ------------------------------------------------------------------------------
detect_default_compose_file() {
    if [[ "${REPO_DIR}" == *-src && -f "${REPO_DIR%-src}/docker-compose.yml" ]]; then
        printf '%s\n' "${REPO_DIR%-src}/docker-compose.yml"
    else
        printf '%s\n' "${REPO_DIR}/docker-compose.yml"
    fi
}

detect_compose_health_port() {
    local compose_path="$1"
    [[ -f "${compose_path}" ]] || return 0
    awk '
        {
            line = $0
            sub(/\r$/, "", line)
            sub(/[[:space:]]*#.*/, "", line)
            if (line ~ /^[[:space:]]*-[[:space:]]*/) {
                sub(/^[[:space:]]*-[[:space:]]*/, "", line)
                gsub(/^[[:space:]]+|[[:space:]]+$/, "", line)
                gsub(/^["'\'']|["'\'']$/, "", line)
                sub(/\/[Tt][Cc][Pp]$/, "", line)
                if (line ~ /^(\[[^]]+\]:|[0-9A-Za-z._-]+:)?[0-9]+:2048$/) {
                    sub(/:2048$/, "", line)
                    sub(/^.*:/, "", line)
                    if (line ~ /^[1-9][0-9]*$/ && (line + 0) <= 65535) {
                        print line
                        exit
                    }
                }
            }
        }
    ' "${compose_path}"
}

resolve_deploy_defaults() {
    if [[ -z "${COMPOSE_FILE}" ]]; then
        COMPOSE_FILE="$(detect_default_compose_file)"
    fi
    if [[ -z "${HEALTH_URL}" ]]; then
        local detected_port=""
        detected_port="$(detect_compose_health_port "${COMPOSE_FILE}")"
        if [[ -n "${detected_port}" ]]; then
            HEALTH_URL="http://127.0.0.1:${detected_port}/health"
        else
            HEALTH_URL="http://127.0.0.1:2048/health"
        fi
    fi
}

# ------------------------------------------------------------------------------
# 宿主机内存与 Swap 水位检查
# ------------------------------------------------------------------------------
check_host_memory() {
    log_step "宿主机内存与 Swap 水位检查"
    if [[ -r /proc/meminfo ]]; then
        local mem_total_kb mem_avail_kb swap_total_kb swap_free_kb
        read -r mem_total_kb mem_avail_kb swap_total_kb swap_free_kb < <(
            awk '
                $1 == "MemTotal:"     { mem_total = $2 }
                $1 == "MemAvailable:" { mem_avail = $2 }
                $1 == "SwapTotal:"    { swap_total = $2 }
                $1 == "SwapFree:"     { swap_free = $2 }
                END {
                    printf "%d %d %d %d\n", mem_total + 0, mem_avail + 0, swap_total + 0, swap_free + 0
                }
            ' /proc/meminfo
        )
        local mem_total_mib=$(( mem_total_kb / 1024 ))
        local mem_avail_mib=$(( mem_avail_kb / 1024 ))
        local mem_used_mib=$(( mem_total_mib - mem_avail_mib ))
        local swap_total_mib=$(( swap_total_kb / 1024 ))
        local swap_free_mib=$(( swap_free_kb / 1024 ))
        local swap_used_mib=$(( swap_total_mib - swap_free_mib ))

        log_info "内存水位: 总计 ${mem_total_mib} MiB | 已用(含不可回收) ${mem_used_mib} MiB | 可用(MemAvailable) ${mem_avail_mib} MiB"
        log_info "Swap 水位: 总计 ${swap_total_mib} MiB | 已用 ${swap_used_mib} MiB | 剩余 ${swap_free_mib} MiB"

        if [[ "${mem_avail_mib}" -lt "${MEM_WARN_THRESHOLD_MIB}" ]]; then
            log_warn "========================================================================="
            log_warn "警告：当前可用内存 MemAvailable=${mem_avail_mib} MiB < ${MEM_WARN_THRESHOLD_MIB} MiB 安全阈值！"
            log_warn "本地 CGO/SpiderMonkey 静态链接阶段可能触发高 Swap 或 OOM，建议："
            log_warn "  1) 进一步降低并发: --go-p 1 --gomemlimit 1024MiB"
            log_warn "  2) 改用零本地编译模式: --from-ghcr 或 --from-release"
            log_warn "脚本不会强制中止，将继续执行，请留意系统内存状态。"
            log_warn "========================================================================="
        else
            log_ok "可用内存充足 (${mem_avail_mib} MiB >= ${MEM_WARN_THRESHOLD_MIB} MiB)"
        fi
    elif command -v free >/dev/null 2>&1; then
        free -h
    else
        log_warn "无法读取 /proc/meminfo 且未找到 free 命令，跳过内存水位检测"
    fi
}

# ------------------------------------------------------------------------------
# 版本号自动探测（--version > git 精确 tag > Dockerfile ARG VERSION > dev）
# ------------------------------------------------------------------------------
detect_version() {
    if [[ -n "${EXPLICIT_VERSION}" ]]; then
        RESOLVED_VERSION="${EXPLICIT_VERSION}"
        VERSION_SOURCE="命令行 --version 参数"
        return 0
    fi

    local git_tag=""
    if command -v git >/dev/null 2>&1 && git -C "${REPO_DIR}" rev-parse --git-dir >/dev/null 2>&1; then
        git_tag="$(git -C "${REPO_DIR}" describe --tags --exact-match 2>/dev/null || true)"
    fi
    if [[ -n "${git_tag}" ]]; then
        RESOLVED_VERSION="${git_tag}"
        VERSION_SOURCE="git describe --tags --exact-match"
        return 0
    fi

    local df_ver=""
    if [[ -f "${REPO_DIR}/Dockerfile" ]]; then
        df_ver="$(
            awk '
                /^[[:space:]]*ARG[[:space:]]+VERSION=/ {
                    sub(/^[[:space:]]*ARG[[:space:]]+VERSION=/, "")
                    sub(/[[:space:]]*#.*/, "")
                    gsub(/\r/, "")
                    gsub(/^[[:space:]]+|[[:space:]]+$/, "")
                    gsub(/^["'\'']|["'\'']$/, "")
                    if (length($0) > 0) val = $0
                }
                END { if (length(val) > 0) print val }
            ' "${REPO_DIR}/Dockerfile"
        )"
    fi
    if [[ -n "${df_ver}" ]]; then
        RESOLVED_VERSION="${df_ver}"
        VERSION_SOURCE="Dockerfile 默认 ARG VERSION"
        return 0
    fi

    RESOLVED_VERSION="dev"
    VERSION_SOURCE="兜底默认值"
}

# ------------------------------------------------------------------------------
# 本机架构探测（x86_64 -> amd64, aarch64/arm64 -> arm64）
# ------------------------------------------------------------------------------
detect_host_arch() {
    local raw_arch
    raw_arch="$(uname -m)"
    case "${raw_arch}" in
        x86_64|amd64) printf 'amd64\n' ;;
        aarch64|arm64) printf 'arm64\n' ;;
        *) die "不支持的宿主机 CPU 架构: ${raw_arch}（仅支持 x86_64/amd64 或 aarch64/arm64）" ;;
    esac
}

# ------------------------------------------------------------------------------
# 前端产物新鲜度检查（--web=auto|reuse|build）
# ------------------------------------------------------------------------------
resolve_web_strategy() {
    local dist_dir="${REPO_DIR}/internal/webui/dist"
    local dist_index="${dist_dir}/index.html"

    case "${WEB_MODE}" in
        build)
            WEB_STRATEGY_RESOLVED="build"
            WEB_DECISION_REASON="已显式指定 --web=build，强制在容器内串行执行 --target web"
            return 0
            ;;
        reuse)
            if [[ ! -s "${dist_index}" ]]; then
                die "已指定 --web=reuse，但未找到有效的宿主机前端产物 (${dist_index})。请先执行: cd \"${REPO_DIR}/web\" && npm run build"
            fi
            WEB_STRATEGY_RESOLVED="reuse"
            WEB_DECISION_REASON="已显式指定 --web=reuse，强制复用宿主机 ${dist_dir}"
            return 0
            ;;
        auto)
            if [[ ! -s "${dist_index}" ]]; then
                WEB_STRATEGY_RESOLVED="build"
                WEB_DECISION_REASON="未检测到有效前端产物 (${dist_index} 缺失或为空)，将在容器内串行构建 web 阶段"
                return 0
            fi

            local -a check_paths=()
            local rel
            for rel in \
                "web/src" \
                "web/public" \
                "web/index.html" \
                "web/package.json" \
                "web/package-lock.json" \
                "web/vite.config.ts" \
                "web/pdfjs-slim.ts"; do
                if [[ -e "${REPO_DIR}/${rel}" ]]; then
                    check_paths+=("${REPO_DIR}/${rel}")
                fi
            done

            local newer_file=""
            if [[ "${#check_paths[@]}" -gt 0 ]]; then
                newer_file="$(
                    find "${check_paths[@]}" \
                        \( -name node_modules -type d -prune \) -o \
                        \( -type f -newer "${dist_index}" -print -quit \)
                )"
            fi

            if [[ -n "${newer_file}" ]]; then
                local rel_newer="${newer_file#"${REPO_DIR}/"}"
                WEB_STRATEGY_RESOLVED="build"
                WEB_DECISION_REASON="检测到前端源码较新 (${rel_newer} 新于 internal/webui/dist/index.html)，将在容器内串行构建 web 阶段"
            else
                WEB_STRATEGY_RESOLVED="reuse"
                WEB_DECISION_REASON="宿主机 internal/webui/dist 产物新鲜（所有 web 核心源码均不新于 dist/index.html），跳过 web 阶段与 node:24 容器"
            fi
            ;;
    esac
}

# ------------------------------------------------------------------------------
# Docker 公共辅助函数
# ------------------------------------------------------------------------------
get_image_id() {
    local ref="$1"
    if ! command -v docker >/dev/null 2>&1; then
        return 0
    fi
    docker image inspect --format '{{.Id}}' "${ref}" 2>/dev/null || true
}

build_common_docker_args() {
    DOCKER_COMMON_ARGS=()
    if [[ -n "${BUILDER}" ]]; then
        DOCKER_COMMON_ARGS+=(--builder "${BUILDER}")
    fi
    if [[ -n "${CGROUP_PARENT}" ]]; then
        DOCKER_COMMON_ARGS+=(--cgroup-parent "${CGROUP_PARENT}")
    fi
    if [[ -n "${PROGRESS}" ]]; then
        DOCKER_COMMON_ARGS+=(--progress "${PROGRESS}")
    fi
}

# ------------------------------------------------------------------------------
# 新镜像校验（OCI version label 与 Entrypoint）
# ------------------------------------------------------------------------------
verify_new_image() {
    local expected_ver="${1:-}"
    log_step "校验新镜像元数据 (${IMAGE})"

    if [[ "${DRY_RUN}" == true ]]; then
        printf "%s[DRY-RUN]%s docker image inspect --format 'Id={{.Id}} Version={{if .Config.Labels}}{{index .Config.Labels \"org.opencontainers.image.version\"}}{{end}} Entrypoint={{json .Config.Entrypoint}} Cmd={{json .Config.Cmd}}' %s\n" \
            "${C_YELLOW}" "${C_RESET}" "$(format_cmd "${IMAGE}")"
        if [[ -n "${expected_ver}" ]]; then
            log_info "[DRY-RUN] 将核对 org.opencontainers.image.version == ${expected_ver}"
        else
            log_info "[DRY-RUN] 将输出并核对镜像的 org.opencontainers.image.version 标签"
        fi
        if [[ "${SLIM}" == true ]]; then
            log_info "[DRY-RUN] 将核对 Slim 镜像启动配置 (Entrypoint 通常为 null, Cmd 包含 aistudio2api)"
        else
            log_info "[DRY-RUN] 将核对完整版镜像 Entrypoint 包含 /usr/bin/tini"
        fi
        return 0
    fi

    NEW_IMAGE_ID="$(get_image_id "${IMAGE}")"
    if [[ -z "${NEW_IMAGE_ID}" ]]; then
        die "未找到目标镜像 ${IMAGE}，构建或拉取可能未正确导出到本地 Docker 镜像库"
    fi

    local actual_ver actual_entrypoint actual_cmd
    actual_ver="$(docker image inspect --format '{{if .Config.Labels}}{{index .Config.Labels "org.opencontainers.image.version"}}{{end}}' "${IMAGE}" 2>/dev/null || true)"
    actual_entrypoint="$(docker image inspect --format '{{json .Config.Entrypoint}}' "${IMAGE}" 2>/dev/null || true)"
    actual_cmd="$(docker image inspect --format '{{json .Config.Cmd}}' "${IMAGE}" 2>/dev/null || true)"

    log_info "新镜像 ID    : ${NEW_IMAGE_ID}"
    log_info "OCI Version  : ${actual_ver:-<未设置>}"
    log_info "Entrypoint   : ${actual_entrypoint}"
    log_info "Cmd          : ${actual_cmd}"

    if [[ -n "${expected_ver}" ]]; then
        if [[ "${actual_ver}" == "${expected_ver}" ]]; then
            log_ok "OCI 版本标签校验通过: ${actual_ver}"
        else
            log_warn "OCI 版本标签 (${actual_ver:-<未设置>}) 与期望版本 (${expected_ver}) 不一致"
        fi
    else
        if [[ -n "${actual_ver}" ]]; then
            log_ok "已读取 OCI 版本标签: ${actual_ver}"
        else
            log_warn "目标镜像未设置 org.opencontainers.image.version 标签"
        fi
    fi

    if [[ "${SLIM}" == true ]]; then
        if [[ "${actual_cmd}" == *"aistudio2api"* || "${actual_entrypoint}" == *"aistudio2api"* ]]; then
            log_ok "Slim 镜像入口配置校验通过 (Entrypoint=${actual_entrypoint}, Cmd=${actual_cmd})"
        else
            log_warn "Slim 镜像启动配置异常 (Entrypoint=${actual_entrypoint}, Cmd=${actual_cmd})"
        fi
    else
        if [[ "${actual_entrypoint}" == *"/usr/bin/tini"* ]]; then
            log_ok "完整版镜像 Entrypoint 校验通过 (${actual_entrypoint})"
        else
            log_warn "完整版镜像 Entrypoint 未包含 /usr/bin/tini，实际为: ${actual_entrypoint}"
        fi
    fi
}

# ------------------------------------------------------------------------------
# 可选部署、健康检查与旧镜像清理（--deploy）
# ------------------------------------------------------------------------------
poll_health() {
    log_step "等待服务健康检查 (${HEALTH_URL}，超时 ${HEALTH_TIMEOUT}s)"

    if [[ "${DRY_RUN}" == true ]]; then
        printf "%s[DRY-RUN]%s 每秒轮询 (最多 %ss): curl -fsS --max-time 3 --noproxy '127.0.0.1,localhost,::1' %s（确认返回包含 ok）\n" \
            "${C_YELLOW}" "${C_RESET}" "${HEALTH_TIMEOUT}" "$(format_cmd "${HEALTH_URL}")"
        return 0
    fi

    require_cmd curl
    local elapsed=0
    local body=""
    while [[ "${elapsed}" -lt "${HEALTH_TIMEOUT}" ]]; do
        elapsed=$(( elapsed + 1 ))
        if body="$(curl -fsS --max-time 3 --noproxy '127.0.0.1,localhost,::1' "${HEALTH_URL}" 2>/dev/null)"; then
            if printf '%s' "${body}" | grep -qE '"status"[[:space:]]*:[[:space:]]*"ok"' || [[ "${body}" == "ok" ]]; then
                log_ok "健康检查通过（耗时 ${elapsed}s）: ${body}"
                return 0
            fi
        fi
        sleep 1
    done

    die "健康检查超时（${HEALTH_TIMEOUT}s 内 ${HEALTH_URL} 未返回 ok）；已中止旧镜像清理以便回滚。请检查日志: docker compose -f \"${COMPOSE_FILE}\" logs --tail=50"
}

deploy_and_cleanup() {
    log_step "执行 Docker Compose 重建部署"

    if [[ ! -f "${COMPOSE_FILE}" ]]; then
        if [[ "${DRY_RUN}" == true ]]; then
            log_warn "Compose 文件当前不存在: ${COMPOSE_FILE}（dry-run 继续演示命令）"
        else
            die "未找到 Docker Compose 文件: ${COMPOSE_FILE}"
        fi
    fi

    if [[ "${IMAGE}" != "aistudio2api:latest" ]]; then
        log_warn "目标镜像为 '${IMAGE}'（非默认 aistudio2api:latest），请确认 ${COMPOSE_FILE} 中引用的是同一镜像名"
    fi

    run_cmd docker compose -f "${COMPOSE_FILE}" up -d --force-recreate

    poll_health

    log_step "旧镜像清理检查"
    if [[ "${DRY_RUN}" == true ]]; then
        if [[ -n "${OLD_IMAGE_ID}" ]]; then
            log_info "[DRY-RUN] 记录到旧镜像 ID: ${OLD_IMAGE_ID}"
            log_info "[DRY-RUN] 条件：当 NEW_IMAGE_ID 非空且 NEW_IMAGE_ID != ${OLD_IMAGE_ID} 时执行："
            run_cmd docker rmi "${OLD_IMAGE_ID}"
            run_cmd docker image prune -f
        else
            log_info "[DRY-RUN] 当前宿主机无旧的 ${IMAGE}；若存在旧镜像且与新镜像 ID 不同，将执行："
            printf '%s[DRY-RUN]%s docker rmi <OLD_IMAGE_ID>\n' "${C_YELLOW}" "${C_RESET}"
            run_cmd docker image prune -f
        fi
        log_info "[DRY-RUN] 保护策略：严禁执行 docker builder prune，始终保留 BuildKit 缓存"
        return 0
    fi

    if [[ -n "${OLD_IMAGE_ID}" && -n "${NEW_IMAGE_ID}" && "${OLD_IMAGE_ID}" != "${NEW_IMAGE_ID}" ]]; then
        log_info "检测到新旧镜像不同，清理旧镜像 ${OLD_IMAGE_ID} -> 新镜像 ${NEW_IMAGE_ID}"
        if ! run_cmd docker rmi "${OLD_IMAGE_ID}"; then
            log_warn "删除旧镜像 ${OLD_IMAGE_ID} 未成功（可能仍被其他 tag 或容器引用），继续清理悬空镜像"
        fi
        run_cmd docker image prune -f
        log_ok "旧镜像清理完成（已保留 BuildKit 构建缓存，未执行 docker builder prune）"
    elif [[ -z "${OLD_IMAGE_ID}" ]]; then
        log_info "操作前宿主机不存在旧的 ${IMAGE}，跳过旧镜像清理"
    else
        log_info "新旧镜像 ID 相同 (${NEW_IMAGE_ID})，无需清理旧镜像"
    fi
}

# ------------------------------------------------------------------------------
# 模式 1：本地低内存串行源码构建（--local）
# ------------------------------------------------------------------------------
run_local_mode() {
    require_cmd docker
    [[ -f "${REPO_DIR}/Dockerfile" ]] || die "未找到 Dockerfile: ${REPO_DIR}/Dockerfile"

    export DOCKER_BUILDKIT=1

    check_host_memory
    detect_version
    resolve_web_strategy
    build_common_docker_args

    local runtime_target="runtime"
    if [[ "${SLIM}" == true ]]; then
        runtime_target="runtime-slim"
    fi

    log_step "本地低内存串行构建配置总览"
    log_info "仓库目录       : ${REPO_DIR}"
    log_info "目标镜像       : ${IMAGE} (slim=${SLIM})"
    log_info "版本号         : ${RESOLVED_VERSION}（来源: ${VERSION_SOURCE}）"
    log_info "前端策略       : --web=${WEB_MODE} -> ${WEB_STRATEGY_RESOLVED}"
    log_info "前端判定说明   : ${WEB_DECISION_REASON}"
    log_info "Go 低内存参数  : GO_BUILD_P=${GO_BUILD_P}, GOGC=${GOGC}, GOMEMLIMIT=${GOMEMLIMIT}"
    log_info "CGO 编译标志   : CGO_CFLAGS='${CGO_CFLAGS}', CGO_CXXFLAGS='${CGO_CXXFLAGS}'"
    if [[ "${WEB_STRATEGY_RESOLVED}" == "build" ]]; then
        log_info "Web 低内存参数 : NODE_OPTIONS='${NODE_OPTIONS}', RAYON_NUM_THREADS=${RAYON_NUM_THREADS}, TOKIO_WORKER_THREADS=${TOKIO_WORKER_THREADS}, UV_THREADPOOL_SIZE=${UV_THREADPOOL_SIZE}, MIMALLOC_PURGE_DELAY=${MIMALLOC_PURGE_DELAY}"
    fi
    if [[ -n "${BUILDER}" ]]; then
        log_info "Buildx Builder : ${BUILDER}"
    fi
    if [[ -n "${CGROUP_PARENT}" ]]; then
        log_info "Cgroup Parent  : ${CGROUP_PARENT}"
    fi
    log_info "原镜像 ID      : ${OLD_IMAGE_ID:-<无>}"

    # 第 1 步：串行预热基础运行时层，避免 373 MB apt-get 与 web/build 阶段并发叠加内存
    log_step "第 1/3 步：串行预热基础运行时层 (--target ${runtime_target})"
    local -a step1_cmd=(
        docker build
        ${DOCKER_COMMON_ARGS[@]+"${DOCKER_COMMON_ARGS[@]}"}
        -f "${REPO_DIR}/Dockerfile"
        --target "${runtime_target}"
        "${REPO_DIR}"
    )
    run_cmd "${step1_cmd[@]}"

    # 第 2 步：智能前端处理（复用宿主机产物 或 串行预热 --target web）
    local -a web_build_args=(
        --build-arg "NODE_OPTIONS=${NODE_OPTIONS}"
        --build-arg "RAYON_NUM_THREADS=${RAYON_NUM_THREADS}"
        --build-arg "TOKIO_WORKER_THREADS=${TOKIO_WORKER_THREADS}"
        --build-arg "UV_THREADPOOL_SIZE=${UV_THREADPOOL_SIZE}"
        --build-arg "MIMALLOC_PURGE_DELAY=${MIMALLOC_PURGE_DELAY}"
    )
    if [[ "${WEB_STRATEGY_RESOLVED}" == "reuse" ]]; then
        log_step "第 2/3 步：跳过容器内 web 构建（复用宿主机 internal/webui/dist）"
        log_ok "${WEB_DECISION_REASON}"
    else
        log_step "第 2/3 步：串行预热前端构建层 (--target web)"
        local -a step2_cmd=(
            docker build
            ${DOCKER_COMMON_ARGS[@]+"${DOCKER_COMMON_ARGS[@]}"}
            -f "${REPO_DIR}/Dockerfile"
            --target web
            "${web_build_args[@]}"
            "${REPO_DIR}"
        )
        run_cmd "${step2_cmd[@]}"
    fi

    # 第 3 步：构建最终目标镜像
    local final_stage_desc="默认完整版"
    if [[ "${SLIM}" == true ]]; then
        final_stage_desc="--target slim (Alpine 精简版)"
    fi
    log_step "第 3/3 步：构建最终目标镜像 (${final_stage_desc} -> ${IMAGE})"

    local -a step3_cmd=(
        docker build
        ${DOCKER_COMMON_ARGS[@]+"${DOCKER_COMMON_ARGS[@]}"}
        -f "${REPO_DIR}/Dockerfile"
    )
    if [[ "${SLIM}" == true ]]; then
        step3_cmd+=(--target slim)
    fi

    step3_cmd+=(
        --build-arg "VERSION=${RESOLVED_VERSION}"
        --build-arg "GO_BUILD_P=${GO_BUILD_P}"
        --build-arg "GOGC=${GOGC}"
        --build-arg "GOMEMLIMIT=${GOMEMLIMIT}"
        --build-arg "CGO_CFLAGS=${CGO_CFLAGS}"
        --build-arg "CGO_CXXFLAGS=${CGO_CXXFLAGS}"
    )

    if [[ "${WEB_STRATEGY_RESOLVED}" == "reuse" ]]; then
        step3_cmd+=(--build-context "web-assets=${REPO_DIR}/internal/webui/dist")
    else
        # 传入与第 2 步一致的 web ARG，确保 BuildKit 100% 命中第 2 步已预热的 web 缓存
        step3_cmd+=("${web_build_args[@]}")
    fi

    if [[ -n "${BUILDER}" ]]; then
        step3_cmd+=(--load)
    fi

    step3_cmd+=(
        -t "${IMAGE}"
        "${REPO_DIR}"
    )
    run_cmd "${step3_cmd[@]}"

    verify_new_image "${RESOLVED_VERSION}"
}

# ------------------------------------------------------------------------------
# 模式 2：从 GHCR 拉取 CI 预构建镜像（--from-ghcr）
# ------------------------------------------------------------------------------
run_ghcr_mode() {
    require_cmd docker

    local ghcr_tag
    if [[ -n "${EXPLICIT_VERSION}" ]]; then
        if [[ "${SLIM}" == true ]]; then
            ghcr_tag="${EXPLICIT_VERSION}-slim"
        else
            ghcr_tag="${EXPLICIT_VERSION}"
        fi
    else
        if [[ "${SLIM}" == true ]]; then
            ghcr_tag="slim"
        else
            ghcr_tag="latest"
        fi
    fi

    local ghcr_image="${GHCR_REPO}:${ghcr_tag}"

    log_step "GHCR 预构建镜像拉取配置总览"
    log_info "远程镜像  : ${ghcr_image}"
    log_info "本地标签  : ${IMAGE} (slim=${SLIM})"
    log_info "原镜像 ID : ${OLD_IMAGE_ID:-<无>}"

    log_step "第 1/2 步：拉取 GHCR 镜像"
    run_cmd docker pull "${ghcr_image}"

    log_step "第 2/2 步：标记为本地镜像 (${IMAGE})"
    if [[ "${ghcr_image}" != "${IMAGE}" ]]; then
        run_cmd docker tag "${ghcr_image}" "${IMAGE}"
    else
        log_info "远程镜像名与目标标签一致，跳过 docker tag"
    fi

    verify_new_image "${EXPLICIT_VERSION}"
}

# ------------------------------------------------------------------------------
# 模式 3：下载 GitHub Release 二进制并本地打包（--from-release）
# ------------------------------------------------------------------------------
run_release_mode() {
    require_cmd docker
    require_cmd tar
    [[ -f "${REPO_DIR}/Dockerfile" ]] || die "未找到 Dockerfile: ${REPO_DIR}/Dockerfile"

    export DOCKER_BUILDKIT=1

    detect_version
    if [[ -z "${RESOLVED_VERSION}" || "${RESOLVED_VERSION}" == "dev" ]]; then
        die "--from-release 模式需要明确的 Release 版本标签（例如 --version v0.4.2），当前解析结果为 '${RESOLVED_VERSION}'"
    fi

    local host_arch target_arch
    host_arch="$(detect_host_arch)"
    target_arch="${ARCH_OVERRIDE:-${host_arch}}"

    local release_target="release"
    if [[ "${SLIM}" == true ]]; then
        release_target="release-slim"
    fi

    local asset_name="aistudio2api-${RESOLVED_VERSION}-linux-${target_arch}.tar.gz"
    local download_url="https://github.com/${GH_REPO}/releases/download/${RESOLVED_VERSION}/${asset_name}"

    build_common_docker_args

    local work_dir
    if [[ "${DRY_RUN}" == true ]]; then
        work_dir="/tmp/aistudio2api-release.XXXXXX"
    else
        TMP_WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/aistudio2api-release.XXXXXX")"
        work_dir="${TMP_WORK_DIR}"
    fi

    local download_dir="${work_dir}/download"
    local ctx_dir="${work_dir}/context"
    local release_bin_dir="${ctx_dir}/release/linux-${target_arch}"
    local tarball_path="${download_dir}/${asset_name}"

    log_step "GitHub Release 零编译打包配置总览"
    log_info "Release 仓库  : ${GH_REPO}"
    log_info "版本号        : ${RESOLVED_VERSION}（来源: ${VERSION_SOURCE}）"
    log_info "目标架构      : linux/${target_arch}（宿主机: ${host_arch}）"
    log_info "目标阶段      : --target ${release_target} (slim=${SLIM})"
    log_info "压缩包名称    : ${asset_name}"
    log_info "本地标签      : ${IMAGE}"
    log_info "临时构建上下文: ${ctx_dir}（独立于仓库目录，退出时由 trap 自动清理）"
    log_info "原镜像 ID     : ${OLD_IMAGE_ID:-<无>}"

    if [[ "${DRY_RUN}" == false ]]; then
        mkdir -p -- "${download_dir}" "${release_bin_dir}"
    else
        run_cmd mkdir -p -- "${download_dir}" "${release_bin_dir}"
    fi

    # 第 1 步：下载 Release 压缩包（优先 gh，缺失或失败时回退 curl -fsSL）
    log_step "第 1/3 步：下载 GitHub Release 产物"
    if command -v gh >/dev/null 2>&1; then
        if [[ "${DRY_RUN}" == true ]]; then
            run_cmd gh release download "${RESOLVED_VERSION}" -R "${GH_REPO}" -p "${asset_name}" -D "${download_dir}" --clobber
            log_info "[DRY-RUN] 若 gh 下载失败，将自动回退至 curl -fsSL（支持环境代理）: ${download_url}"
        else
            if ! run_cmd gh release download "${RESOLVED_VERSION}" -R "${GH_REPO}" -p "${asset_name}" -D "${download_dir}" --clobber; then
                log_warn "gh release download 执行失败，尝试回退使用 curl -fsSL 下载..."
                require_cmd curl
                run_cmd curl -fsSL --retry 3 --retry-delay 2 -o "${tarball_path}" "${download_url}"
            fi
        fi
    else
        log_info "未检测到 gh CLI，回退使用 curl -fsSL 下载（自动继承 HTTP_PROXY/HTTPS_PROXY 等环境代理）"
        require_cmd curl
        run_cmd curl -fsSL --retry 3 --retry-delay 2 -o "${tarball_path}" "${download_url}"
    fi

    # 第 2 步：解压二进制到独立临时上下文的 release/linux-${target_arch}/aistudio2api
    log_step "第 2/3 步：解压二进制到临时构建上下文"
    if [[ "${DRY_RUN}" == true ]]; then
        run_cmd tar -xzf "${tarball_path}" --strip-components=1 -C "${release_bin_dir}"
        run_cmd chmod +x "${release_bin_dir}/aistudio2api"
    else
        [[ -s "${tarball_path}" ]] || die "下载的压缩包不存在或为空: ${tarball_path}"
        run_cmd tar -xzf "${tarball_path}" --strip-components=1 -C "${release_bin_dir}"
        if [[ ! -s "${release_bin_dir}/aistudio2api" ]]; then
            # 兼容无顶层目录的平铺归档
            local fallback_extract="${work_dir}/extract-fallback"
            mkdir -p -- "${fallback_extract}"
            tar -xzf "${tarball_path}" -C "${fallback_extract}"
            local found_bin
            found_bin="$(find "${fallback_extract}" -type f -name aistudio2api -print -quit)"
            [[ -n "${found_bin}" ]] || die "无法在归档 ${asset_name} 中找到 aistudio2api 二进制文件"
            cp -f -- "${found_bin}" "${release_bin_dir}/aistudio2api"
        fi
        run_cmd chmod +x "${release_bin_dir}/aistudio2api"
        log_ok "已就绪二进制文件: ${release_bin_dir}/aistudio2api"
    fi

    # 第 3 步：使用上游 Dockerfile 的 release / release-slim 阶段打包（以临时目录为 context，绝不弄脏仓库）
    log_step "第 3/3 步：打包镜像 (--target ${release_target} -> ${IMAGE})"
    local -a release_build_cmd=(
        docker build
        ${DOCKER_COMMON_ARGS[@]+"${DOCKER_COMMON_ARGS[@]}"}
        -f "${REPO_DIR}/Dockerfile"
        --target "${release_target}"
        --label "org.opencontainers.image.version=${RESOLVED_VERSION}"
    )
    if [[ "${target_arch}" != "${host_arch}" ]]; then
        release_build_cmd+=(--platform "linux/${target_arch}")
    fi
    if [[ -n "${BUILDER}" ]]; then
        release_build_cmd+=(--load)
    fi
    release_build_cmd+=(
        -t "${IMAGE}"
        "${ctx_dir}"
    )
    run_cmd "${release_build_cmd[@]}"

    verify_new_image "${RESOLVED_VERSION}"
}

# ------------------------------------------------------------------------------
# 主流程入口
# ------------------------------------------------------------------------------
main() {
    parse_args "$@"

    if [[ "${DRY_RUN}" == true ]]; then
        log_warn "当前处于 --dry-run 预演模式：仅打印执行计划与命令，不会实际构建镜像或变更容器状态"
    fi

    # 构建/拉取前先记录当前本地镜像完整 ID，用于部署成功后的安全清理对比
    OLD_IMAGE_ID="$(get_image_id "${IMAGE}")"

    case "${MODE}" in
        local)
            run_local_mode
            ;;
        from-ghcr)
            run_ghcr_mode
            ;;
        from-release)
            run_release_mode
            ;;
        *)
            die "内部错误：未知模式 '${MODE}'"
            ;;
    esac

    if [[ "${DEPLOY}" == true ]]; then
        deploy_and_cleanup
    fi

    log_step "全部流程完成"
    if [[ "${DRY_RUN}" == true ]]; then
        log_ok "Dry-run 预演结束（模式=${MODE}, 镜像=${IMAGE}, slim=${SLIM}, deploy=${DEPLOY}）"
    else
        log_ok "操作成功完成（模式=${MODE}, 镜像=${IMAGE}, slim=${SLIM}, deploy=${DEPLOY}）"
    fi
}

main "$@"
