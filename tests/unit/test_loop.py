import threading
import time

from threadchat.common.loop import EventLoop


def run_briefly(loop: EventLoop, seconds: float) -> None:
    loop.call_later(seconds, loop.stop)
    loop.run()


def test_timers_fire_in_order_and_cancel_works():
    loop = EventLoop()
    fired = []
    loop.call_later(0.03, fired.append, "c")
    loop.call_later(0.01, fired.append, "a")
    loop.call_later(0.02, fired.append, "b")
    loop.call_later(0.015, fired.append, "never").cancel()
    run_briefly(loop, 0.06)
    assert fired == ["a", "b", "c"]


def test_post_from_other_threads_runs_on_loop_thread():
    loop = EventLoop()
    seen = []

    def record():
        seen.append(threading.get_ident())

    workers = [threading.Thread(target=loop.post, args=(record,)) for _ in range(5)]
    for w in workers:
        w.start()
    for w in workers:
        w.join()
    loop_thread = loop.start_thread()
    time.sleep(0.05)
    loop.stop()
    loop_thread.join(1)
    assert len(seen) == 5 and set(seen) == {loop_thread.ident}


def test_dispatch_by_type_and_handler_errors_do_not_kill_the_loop():
    loop = EventLoop()
    got = []

    def broken(msg, origin):
        raise RuntimeError("bug")

    loop.on("PING", broken)
    loop.on("PING", lambda msg, origin: got.append(origin))
    loop.on_unhandled(lambda msg, origin: got.append(("unhandled", msg["type"])))
    loop.dispatch({"type": "PING"}, "o1")
    loop.dispatch({"type": "PONG"}, "o2")
    run_briefly(loop, 0.02)
    assert got == ["o1", ("unhandled", "PONG")]
