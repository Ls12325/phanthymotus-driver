"""Q1 LED card. Lifecycle operations never change the physical lights."""
import multiprocessing
import threading
import time

from common.vendor_runtime import action_schema, tool

SERVICE = "/aimdk_5Fmsgs/srv/LedStripCommand"
EFFECTS = {
    "green_flow": (1, "绿色流水"), "rainbow": (2, "彩虹"),
    "dancing": (3, "律动"), "twinkle": (4, "星光闪烁"),
    "tail_increase": (5, "尾部渐亮"), "tail_decrease": (6, "尾部渐暗"),
    "white_flow": (16, "白色填充"), "white_on": (17, "白色常亮"),
    "white_breath": (20, "白色呼吸"),
}
WRITE_ACTIONS = ("steady", "breathe", "blink", "effect", "off")


def integer(args, name, low, high):
    value = args.get(name)
    if type(value) is not int or not low <= value <= high:
        raise ValueError(f"{name} 必须是 {low}–{high} 的整数")
    return value


def command_for(action, args):
    """Validate before creating any connection; never accept arbitrary mode IDs."""
    if not isinstance(args, dict):
        raise ValueError("参数必须是对象")
    command = {"led_strip_mode": 0, "r": 0, "g": 0, "b": 0, "period": 0}
    if action in ("steady", "breathe", "blink"):
        command.update({c: integer(args, c, 0, 255) for c in "rgb"})
        command["led_strip_mode"] = 254 if action == "breathe" else 255
        if action != "steady":
            command["period"] = integer(args, "period_ms", 1, 65535)
    elif action == "effect":
        effect = args.get("effect")
        if not isinstance(effect, str) or effect not in EFFECTS:
            raise ValueError("effect 必须是卡片列出的灯效名称")
        command["led_strip_mode"] = EFFECTS[effect][0]
    elif action != "off":
        raise ValueError("未知灯光操作")
    return command


def result(state, message, *, accepted=False, command_sent=False, **extra):
    return {"state": state, "accepted": accepted, "command_sent": command_sent,
            "execution_confirmed": False, "message": message, **extra}


class LedCard:
    PREFIX = "chest_led"

    def __init__(self, namespace, ros, robot_domain):
        self.domain = robot_domain
        self._lock = threading.Lock()
        self._enabled = False
        self._worker = None
        self._ready = False
        self._started = None
        self._last = None

    def get_tool(self):
        actions = {
            "steady": (["r", "g", "b"], "自定义 RGB 常亮，单次下发。"),
            "breathe": (["r", "g", "b", "period_ms"], "自定义呼吸灯；周期参数为最亮到熄灭的时间，单位毫秒。"),
            "blink": (["r", "g", "b", "period_ms"], "自定义闪烁；周期参数为亮或灭各自保持的时间，完整循环为两倍，单位毫秒。"),
            "effect": (["effect"], "选择官方内置灯效，颜色和周期由固件决定。"),
            "off": ([], "单次请求关闭灯带；系统之后仍可能更改灯效。"),
            "info": ([], "查询连接及最后一次请求；不是灯光实测状态，不改变灯效。"),
            "start": ([], "准备灯光服务，不下发灯效。"),
            "stop": ([], "停止卡片并释放连接；不关灯、不恢复旧灯效。"),
        }
        schema = action_schema(actions, {
            **{c: {"type": "integer", "minimum": 0, "maximum": 255, "default": 128,
                   "description": f"{label}色分量（0–255）"} for c, label in zip("rgb", ("红", "绿", "蓝"))},
            "period_ms": {"type": "integer", "minimum": 1, "maximum": 65535, "default": 1000,
                          "description": "呼吸的最亮到熄灭时间，或闪烁亮/灭各自保持时间；单位 ms。"},
            "effect": {"type": "string", "enum": list(EFFECTS), "default": "rainbow",
                       "description": "；".join(f"{k}={v[1]}" for k, v in EFFECTS.items())},
        })
        schema["properties"]["action"]["description"] = (
            "steady=常亮；breathe=呼吸；blink=闪烁；effect=内置灯效；off=关灯；"
            "info=查询；start=准备服务；stop=停止服务（不关灯）")
        schema["allOf"] = [
            {"if": {"properties": {"action": {"const": name}}, "required": ["action"]},
             "then": {"required": params}} for name, (params, _) in actions.items() if params
        ]
        return tool(self.PREFIX, "actuator",
                    "启元 Q1 胸前灯带：RGB 常亮、呼吸、闪烁及内置灯效。启动画布不会改变灯光。"
                    "灯效请求可能覆盖系统指示，急停、故障或电源告警期间勿执行。"
                    "回执仅表示请求接受，不提供实际颜色回读或灯效完成通知。", schema)

    def _connect(self):
        if self._worker and not self._worker[0].is_alive():
            self._dispose()
        if self._worker is None:
            from led_robot import run_worker
            ctx = multiprocessing.get_context("spawn")
            channel, peer = ctx.Pipe()
            stopping = ctx.Event()
            process = ctx.Process(target=run_worker, args=(self.domain, peer, stopping), daemon=True)
            try:
                process.start()
            except Exception:
                channel.close()
                peer.close()
                raise
            peer.close()
            self._worker = (process, channel, stopping)
            self._started = time.monotonic()
        channel = self._worker[1]
        if not self._ready and channel.poll():
            packet = channel.recv()
            if packet.get("event") != "ready":
                raise RuntimeError(packet.get("message", "灯光 DDS 初始化失败"))
            self._ready = True
        if not self._ready and time.monotonic() - self._started > 60:
            raise TimeoutError("灯光 DDS 初始化超时，本次未发送灯效")
        return channel

    def _dispose(self):
        if self._worker is None:
            return
        process, channel, stopping = self._worker
        self._worker, self._ready, self._started = None, False, None
        stopping.set()
        process.join(timeout=1)
        if process.is_alive():
            process.terminate()
            process.join(timeout=2)
        channel.close()

    def start(self):
        with self._lock:
            self._enabled = True
            self._connect()

    def stop(self):
        # Serialize with pending requests: once stop returns no old request can
        # still be sent. Already sent effects cannot be cancelled by this API.
        with self._lock:
            self._enabled = False
            self._dispose()

    def _info(self, service_ready=None):
        return {"state": "running" if self._enabled else "stopped",
                "connection_state": "ready" if self._ready else "initializing" if self._worker else "idle",
                "service": SERVICE, "service_ready": service_ready,
                "hardware_state": {"state": "unknown", "source": "unavailable",
                                   "reason": "官方接口不提供灯效回读，last_request 不是当前物理灯效"},
                "last_request": self._last}

    def dispatch(self, action, args):
        command = None
        if action in WRITE_ACTIONS:
            try:
                command = command_for(action, args)
            except ValueError as exc:
                return result("rejected", str(exc), code="INVALID_ARGUMENT")
        elif action not in ("info", "start", "stop", self.PREFIX):
            return result("rejected", "未知灯光操作", code="UNKNOWN_ACTION")
        if not self._lock.acquire(blocking=False):
            return result("busy", "上一个灯光请求正在处理，本次未排队")
        submitted = False
        try:
            if action == "stop":
                self._enabled = False
                self._dispose()
                return {**self._info(), "state": "idle", "message": "已停止卡片；未关灯或恢复旧灯效"}
            if action == "start":
                self._enabled = True
                self._connect()
                # Actuator lifecycle readiness is local; it does not mean
                # vendor discovery is complete or a lighting RPC was sent.
                return {**self._info(), "state": "ready"}
            if not self._enabled:
                return self._info() if command is None else result("rejected", "请先启动卡片", code="STOPPED")
            channel = self._connect()
            if not self._ready:
                return self._info() if command is None else result("initializing", "DDS 正在初始化，本次未发送或排队灯效")
            submitted = command is not None
            channel.send({"command": command, "deadline": time.monotonic() + 5})
            if not channel.poll(6):
                raise TimeoutError("灯光服务工作进程回应超时")
            packet = channel.recv()
            if packet.get("event") != "result":
                raise RuntimeError(packet.get("message", "灯光服务工作进程异常"))
            data = packet["data"]
            if command is None:
                return self._info(data["service_ready"])
            self._last = {"action": action, "command": command, "timestamp_ms": int(time.time() * 1000), **data}
            return self._last.copy()
        except (OSError, EOFError, RuntimeError, TimeoutError) as exc:
            self._dispose()
            data = result("unknown" if submitted else "unavailable", str(exc),
                          accepted=None if submitted else False,
                          command_sent=None if submitted else False,
                          code="WORKER_ERROR")
            if submitted:
                data["message"] += "；是否已送达未知，不自动重试"
                self._last = {"action": action, "command": command, "timestamp_ms": int(time.time() * 1000), **data}
            return data
        finally:
            self._lock.release()
