"""Zero-dependency test runner for test_sim2.py, test_sim3.py and test_tb_go.py.

Uses pytest when available; otherwise executes all parametrized tests directly.
Usage: python3 code/run_tests.py
"""
import itertools
import sys
import types
from pathlib import Path

CODE_DIR = Path(__file__).resolve().parent
if str(CODE_DIR) not in sys.path:
    sys.path.insert(0, str(CODE_DIR))


def run_with_shim():
    pytest_mod = types.ModuleType("pytest")

    class _Mark:
        def parametrize(self, argnames, argvalues):
            def deco(fn):
                params = getattr(fn, "_params", [])
                params.append((argnames, argvalues))
                fn._params = params
                return fn
            return deco

    pytest_mod.mark = _Mark()
    sys.modules["pytest"] = pytest_mod

    import test_sim2
    import test_sim3
    import test_tb_go

    total_passed = 0
    total_failed = 0
    for mod in (test_sim2, test_sim3, test_tb_go):
        passed = 0
        failed = 0
        for name in sorted(dir(mod)):
            if not name.startswith("test_"):
                continue
            fn = getattr(mod, name)
            params = list(reversed(getattr(fn, "_params", [])))
            if not params:
                try:
                    fn()
                    passed += 1
                except Exception as exc:
                    print(f"FAIL {mod.__name__}.{name}: {exc}")
                    failed += 1
            else:
                names = [p[0] for p in params]
                vals = [p[1] for p in params]
                for combo in itertools.product(*vals):
                    kw = dict(zip(names, combo))
                    try:
                        fn(**kw)
                        passed += 1
                    except Exception as exc:
                        print(f"FAIL {mod.__name__}.{name}({kw}): {exc}")
                        failed += 1
        print(f"{mod.__name__}: {passed} passed, {failed} failed")
        total_passed += passed
        total_failed += failed
    print(f"TOTAL: {total_passed} passed, {total_failed} failed")
    return 0 if total_failed == 0 else 1


def main():
    try:
        import pytest
    except ImportError:
        sys.exit(run_with_shim())
    sys.exit(pytest.main(["-q", str(CODE_DIR / "test_sim2.py"), str(CODE_DIR / "test_sim3.py"), str(CODE_DIR / "test_tb_go.py")]))


if __name__ == "__main__":
    main()
