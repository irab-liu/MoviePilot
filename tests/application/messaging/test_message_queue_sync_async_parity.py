"""
消息队列同步与异步入口的调度决策一致性测试。
"""

import asyncio
import queue
from typing import Optional
from unittest.mock import Mock, call

import pytest

from app.application.messaging.message import MessageQueueManager
from app.schemas.message import Message
from app.schemas.types import NotificationChannel


@pytest.fixture
def message_queue(monkeypatch: pytest.MonkeyPatch) -> MessageQueueManager:
    """
    构造不启动监控线程的独立消息队列。
    """
    manager = object.__new__(MessageQueueManager)
    manager.queue = queue.Queue()
    manager.send_callback = Mock()
    monkeypatch.setattr(manager, "_is_in_scheduled_time", lambda _now: False)
    return manager


@pytest.mark.parametrize(
    ("immediately", "scheduled", "expected"),
    [
        (False, False, False),
        (False, True, True),
        (True, False, True),
        (True, True, True),
    ],
)
def test_dispatch_plan_combines_immediate_and_schedule_decisions(
    immediately: bool, scheduled: bool, expected: bool
) -> None:
    """
    共享计划应唯一决定立即发送结论并移除内部控制参数。
    """
    callback = Mock()

    send_now, message = MessageQueueManager._build_message_dispatch(
        send_callback=callback,
        explicit_callback=True,
        args=("payload",),
        kwargs={"immediately": immediately, "token": 1},
        scheduled=scheduled,
    )

    assert send_now is expected
    assert message == {
        "args": ("payload",),
        "kwargs": {"token": 1},
        "send_callback": callback,
    }


def test_default_queue_payload_matches_between_sync_and_async(
    message_queue: MessageQueueManager,
) -> None:
    """
    默认回调双入口在免打扰时段应生成完全相同的队列载荷。
    """
    message_queue.send_message("payload", token=1)
    asyncio.run(message_queue.async_send_message("payload", token=1))

    sync_message = message_queue.queue.get_nowait()
    async_message = message_queue.queue.get_nowait()

    assert sync_message == async_message == {
        "args": ("payload",),
        "kwargs": {"token": 1},
    }
    message_queue.send_callback.assert_not_called()


def test_explicit_queue_payload_matches_between_sync_and_async(
    message_queue: MessageQueueManager,
) -> None:
    """
    显式回调双入口排队时都应保留各消息自己的回调身份。
    """
    callback = Mock()

    message_queue.send_message_for(callback, "payload", token=1)
    asyncio.run(
        message_queue.async_send_message_for(callback, "payload", token=1)
    )

    sync_message = message_queue.queue.get_nowait()
    async_message = message_queue.queue.get_nowait()

    assert sync_message == async_message == {
        "args": ("payload",),
        "kwargs": {"token": 1},
        "send_callback": callback,
    }
    callback.assert_not_called()


def test_immediate_delivery_matches_between_sync_and_async(
    message_queue: MessageQueueManager,
) -> None:
    """
    强制立即发送时双入口都应绕过队列并传递相同业务参数。
    """
    callback = message_queue.send_callback

    message_queue.send_message("payload", token=1, immediately=True)
    asyncio.run(
        message_queue.async_send_message("payload", token=1, immediately=True)
    )

    assert callback.call_args_list == [
        call("payload", token=1),
        call("payload", token=1),
    ]
    assert message_queue.queue.empty()


@pytest.mark.parametrize("title", [None, "短标题", "标题\n" * 1000])
@pytest.mark.parametrize("channel", [None, NotificationChannel.Telegram])
def test_delivery_log_summarizes_message_without_changing_payload(
    monkeypatch: pytest.MonkeyPatch,
    title: Optional[str],
    channel: Optional[NotificationChannel],
) -> None:
    """
    发送日志应限制标题长度并省略正文及附加参数，同时完整传递原消息。
    """
    log_info = Mock()
    monkeypatch.setattr("app.application.messaging.message.logger.info", log_info)
    callback = Mock()
    message = Message(channel=channel, title=title, text="长正文" * 10000)
    extra = {"attachment": "附件数据" * 10000}

    MessageQueueManager._send_with_callback(callback, message=message, extra=extra)

    callback.assert_called_once_with(message=message, extra=extra)
    log_info.assert_called_once()
    log_line = log_info.call_args.args[0]
    assert "正文长度=30000" in log_line
    assert (channel.value if channel else "全部") in log_line
    assert repr((title or "")[:80]) in log_line
    assert len(log_line) < 300
    assert "\n" not in log_line
    assert "长正文" not in log_line
    assert "附件数据" not in log_line


def test_custom_delivery_log_omits_arbitrary_payload(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    非标准消息回调仅记录发送动作，避免输出任意大对象。
    """
    log_info = Mock()
    monkeypatch.setattr("app.application.messaging.message.logger.info", log_info)
    callback = Mock()
    payload = {"text": "自定义正文" * 10000}

    MessageQueueManager._send_with_callback(callback, message=payload)

    callback.assert_called_once_with(message=payload)
    log_info.assert_called_once_with("发送消息")


def test_explicit_immediate_delivery_matches_between_sync_and_async(
    message_queue: MessageQueueManager,
) -> None:
    """
    显式回调强制发送时双入口都应绕过队列并移除控制参数。
    """
    callback = Mock()

    message_queue.send_message_for(
        callback, "payload", token=1, immediately=True
    )
    asyncio.run(
        message_queue.async_send_message_for(
            callback, "payload", token=1, immediately=True
        )
    )

    assert callback.call_args_list == [
        call("payload", token=1),
        call("payload", token=1),
    ]
    assert message_queue.queue.empty()
