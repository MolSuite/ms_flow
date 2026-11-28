from ms_flow.engine.engine import default_window


def test_the_default_window_holds_two_tasks_per_worker_on_a_small_executor_toward_one_on_a_big_one():
    assert [default_window(c) for c in (1, 14, 16, 64, 256)] == [2, 28, 32, 80, 272]
    assert default_window(14, pack=20) == 560 and default_window(0) == 2
