"""
lifecycle.py - Robust lifecycle management for background tasks, and the end of what nobody uses any more
"""
import asyncio
import logging
import threading
import traceback
from contextlib import ExitStack
from typing import Dict, Set, Any, Coroutine, Optional, Callable

logger = logging.getLogger(__name__)


def close_all(*resources: Any) -> None:
    """Close them one after the other, also when one of them fails."""
    with ExitStack() as closing:
        for resource in reversed(resources):
            closing.callback(resource.close)


def close_dropped(*resources: Any) -> None:
    """Close what belonged to an object that nobody holds any more: a callback for ``weakref.finalize``.

    Python calls it in the middle of whatever a thread is doing: maybe while that thread holds a lock that the closing
    needs, or serves requests that must not wait for it. So another thread closes. When the process ends it is done at
    once, because no thread can start any more.
    """
    if threading.main_thread().is_alive():
        threading.Thread(target=close_all, args=resources, name="pivot-close", daemon=True).start()
    else:
        close_all(*resources)


class TaskManager:
    """
    Manages background tasks with error handling and supervision.
    Prevents silent failures of critical background processes.
    """
    def __init__(self, max_concurrency: int = 50):
        self.active_tasks: Set[asyncio.Task] = set()
        self._shutdown = False
        self.semaphore = asyncio.Semaphore(max_concurrency)
        self.critical_failures: Dict[str, BaseException] = {}
        self._critical_failure_handler: Optional[Callable[[str, BaseException], None]] = None

    async def _run_bounded(self, coro: Coroutine[Any, Any, Any]) -> Any:
        async with self.semaphore:
            return await coro

    @staticmethod
    def _close_rejected_coroutine(coro: Coroutine[Any, Any, Any]) -> None:
        close = getattr(coro, "close", None)
        if callable(close):
            close()

    @staticmethod
    async def _shutdown_placeholder() -> None:
        await asyncio.sleep(0)

    def set_critical_failure_handler(self, handler: Optional[Callable[[str, BaseException], None]]) -> None:
        self._critical_failure_handler = handler

    def create_task(self, coro: Coroutine[Any, Any, Any], name: str = "task", *, critical: bool = False) -> asyncio.Task:
        """
        Schedule a task for execution.
        """
        if self._shutdown:
            logger.warning(f"Attempted to schedule task '{name}' during shutdown.")
            self._close_rejected_coroutine(coro)
            placeholder = self._shutdown_placeholder()
            try:
                task = asyncio.create_task(placeholder, name=name)
            except RuntimeError:
                self._close_rejected_coroutine(placeholder)
                raise RuntimeError("Task manager is shutting down") from None
            task.cancel()
            return task

        # Wrap the coroutine with the semaphore
        task = asyncio.create_task(self._run_bounded(coro), name=name)
        self.active_tasks.add(task)
        task.add_done_callback(lambda t: self._handle_task_completion(t, name, critical=critical))
        return task

    def cancel_task(self, name: str, *, cancel_all: bool = False) -> bool:
        """
        Cancel task(s) by name. By default, only one matching task is cancelled.
        """
        cancelled = False
        for task in list(self.active_tasks):
            if task.get_name() == name:
                task.cancel()
                cancelled = True
                if not cancel_all:
                    break
        return cancelled

    def _handle_task_completion(self, task: asyncio.Task, name: str, *, critical: bool = False):
        """
        Handle task completion, log exceptions if any.
        """
        self.active_tasks.discard(task)
        try:
            # Check for exceptions
            if task.cancelled():
                logger.info(f"Task '{name}' was cancelled.")
                return
            
            exc = task.exception()
            if exc:
                logger.error(f"Task '{name}' failed with exception: {exc}")
                logger.error(traceback.format_exc())
                if critical:
                    self.critical_failures[name] = exc
                    if self._critical_failure_handler is not None:
                        self._critical_failure_handler(name, exc)
            else:
                logger.debug(f"Task '{name}' completed successfully.")
        except Exception as e:
            logger.error(f"Error handling completion for task '{name}': {e}")

    async def shutdown(self, timeout: float = 5.0):
        """
        Gracefully cancel all active tasks.
        """
        self._shutdown = True
        if not self.active_tasks:
            return

        logger.info(f"Cancelling {len(self.active_tasks)} active tasks...")
        for task in self.active_tasks:
            task.cancel()
        
        # Wait for tasks to cancel
        results = await asyncio.gather(*self.active_tasks, return_exceptions=True)
        logger.info("All tasks shutdown.")

# Global instance for easy access if needed, though dependency injection is preferred
_global_task_manager = TaskManager()

def get_task_manager() -> TaskManager:
    return _global_task_manager
