"""
Python job scheduling for humans.

github.com/dbader/schedule

An in-process scheduler for periodic jobs that uses the builder pattern
for configuration. Schedule lets you run Python functions (or any other
callable) periodically at pre-determined intervals using a simple,
human-friendly syntax.

Inspired by Addam Wiggins' article "Rethinking Cron" [1] and the
"clockwork" Ruby module [2][3].

Features:
    - A simple to use API for scheduling jobs.
    - Very lightweight and no external dependencies.
    - Excellent test coverage.
    - Tested on Python 3.7, 3.8, 3.9, 3.10, 3.11 and 3.12

Usage:
    >>> import schedule
    >>> import time

    >>> def job(message='stuff'):
    >>>     print("I'm working on:", message)

    >>> schedule.every(10).minutes.do(job)
    >>> schedule.every(5).to(10).days.do(job)
    >>> schedule.every().hour.do(job, message='things')
    >>> schedule.every().day.at("10:30").do(job)

    >>> while True:
    >>>     schedule.run_pending()
    >>>     time.sleep(1)

[1] https://adam.herokuapp.com/past/2010/4/13/rethinking_cron/
[2] https://github.com/Rykian/clockwork
[3] https://adam.herokuapp.com/past/2010/6/30/replace_cron_with_clockwork/
"""

from collections.abc import Hashable
import datetime
import functools
import logging
import random
import re
import time
import threading
from typing import Set, List, Optional, Callable, Union, Dict, Type, Tuple

logger = logging.getLogger("schedule")


class ScheduleError(Exception):
    """Base schedule exception"""

    pass


class ScheduleValueError(ScheduleError):
    """Base schedule value error"""

    pass


class IntervalError(ScheduleValueError):
    """An improper interval was used"""

    pass


class JobTimeoutError(ScheduleError):
    """Job execution timed out"""

    pass


class JobExecutionError(ScheduleError):
    """Job execution failed"""

    def __init__(self, message: str, original_exception: Exception):
        super().__init__(message)
        self.original_exception = original_exception


class JobFrozenError(ScheduleError):
    """Job is frozen due to too many consecutive failures"""

    pass


class CancelJob:
    """
    Can be returned from a job to unschedule itself.
    """

    pass


class FrozenJob:
    """
    Can be returned from a job to freeze itself temporarily due to failures.
    """

    pass


class ExceptionHandler:
    """    Base class for custom exception handlers.    """

    def handle_exception(self, job: 'Job', exception: Exception, stack_trace=None) -> bool:
        """        Handle an exception raised during job execution.
        
        :param job: The job that raised the exception        :param exception: The exception raised        :param stack_trace: Optional stack trace of the exception        :return: True if the job should be retried, False otherwise        """
        return False


class DefaultExceptionHandler(ExceptionHandler):
    """    Default exception handler that logs exceptions and returns False (no retry).    """

    def handle_exception(self, job: 'Job', exception: Exception, stack_trace=None) -> bool:
        if stack_trace:
            logger.error(f"Job {job} raised an exception: {exception}\nStack trace:\n{stack_trace}")
        else:
            logger.exception(f"Job {job} raised an exception: {exception}")
        return False


class ExceptionStats:
    """    Tracks exception statistics for jobs with enhanced context information.    """

    def __init__(self):
        self.exception_counts: Dict[Type[Exception], int] = {}
        self.total_exceptions: int = 0
        self.consecutive_failures: int = 0
        self.last_exception: Optional[Exception] = None
        self.last_exception_time: Optional[datetime.datetime] = None
        self.exception_history: List[Tuple[datetime.datetime, Exception, str]] = []  # (time, exception, stack_trace)
        self.execution_times: List[float] = []  # Execution times in seconds
        self.max_execution_time: float = 0.0
        self.min_execution_time: float = float('inf')
        self.avg_execution_time: float = 0.0

    def record_exception(self, exception: Exception, stack_trace: Optional[str] = None):
        exception_type = type(exception)
        self.exception_counts[exception_type] = self.exception_counts.get(exception_type, 0) + 1
        self.total_exceptions += 1
        self.consecutive_failures += 1
        self.last_exception = exception
        self.last_exception_time = datetime.datetime.now()
        
        # Record exception history with stack trace
        if stack_trace:
            self.exception_history.append((self.last_exception_time, exception, stack_trace))
            # Keep only last 100 exceptions to prevent memory issues
            if len(self.exception_history) > 100:
                self.exception_history.pop(0)

    def record_execution_time(self, execution_time: float):
        """Record job execution time for performance monitoring."""
        self.execution_times.append(execution_time)
        self.max_execution_time = max(self.max_execution_time, execution_time)
        self.min_execution_time = min(self.min_execution_time, execution_time)
        self.avg_execution_time = sum(self.execution_times) / len(self.execution_times)
        
        # Keep only last 1000 execution times to prevent memory issues
        if len(self.execution_times) > 1000:
            self.execution_times.pop(0)

    def reset_consecutive_failures(self):
        self.consecutive_failures = 0

    def get_exception_type_distribution(self) -> Dict[str, int]:
        return {str(exception_type): count for exception_type, count in self.exception_counts.items()}

    def get_recent_exceptions(self, limit: int = 10) -> List[Tuple[datetime.datetime, Exception, str]]:
        """Get recent exceptions with their stack traces."""
        return self.exception_history[-limit:]

    def get_performance_stats(self) -> Dict[str, float]:
        """Get performance statistics for job execution times."""
        if not self.execution_times:
            return {
                'count': 0,
                'avg': 0.0,
                'min': 0.0,
                'max': 0.0,
                'latest': 0.0
            }
        
        return {
            'count': len(self.execution_times),
            'avg': self.avg_execution_time,
            'min': self.min_execution_time,
            'max': self.max_execution_time,
            'latest': self.execution_times[-1]
        }

    def get_failure_rate(self, time_window: Optional[datetime.timedelta] = None) -> float:
        """Get failure rate within a specified time window."""
        if not time_window:
            # Return overall failure rate
            total_executions = len(self.execution_times)
            if total_executions == 0:
                return 0.0
            return self.total_exceptions / total_executions
        
        # Calculate failure rate within time window
        now = datetime.datetime.now()
        start_time = now - time_window
        
        exceptions_in_window = [
            ex for ex_time, ex, _ in self.exception_history 
            if ex_time >= start_time
        ]
        
        executions_in_window = [
            et for et_time, et in zip(
                [ex_time for ex_time, _, _ in self.exception_history],
                self.execution_times
            )
            if et_time >= start_time
        ]
        
        total_executions = len(executions_in_window)
        if total_executions == 0:
            return 0.0
        
        return len(exceptions_in_window) / total_executions

    def clear_history(self):
        """Clear exception and execution time history."""
        self.exception_history.clear()
        self.execution_times.clear()
        self.max_execution_time = 0.0
        self.min_execution_time = float('inf')
        self.avg_execution_time = 0.0


# Global default exception handler
default_exception_handler = DefaultExceptionHandler()

# Global exception callback
exception_callback: Optional[Callable[[Job, Exception, str], None]] = None


class Scheduler:
    """
    Objects instantiated by the :class:`Scheduler <Scheduler>` are
    factories to create jobs, keep record of scheduled jobs and
    handle their execution.
    """

    def __init__(self) -> None:
        self.jobs: List[Job] = []
        self.exception_handler: ExceptionHandler = default_exception_handler
        self.exception_callback: Optional[Callable[[Job, Exception, str], None]] = exception_callback
        self.heartbeat_interval: int = 60  # seconds
        self.last_heartbeat: Optional[datetime.datetime] = None
        self._heartbeat_thread: Optional[threading.Thread] = None
        self._stop_heartbeat: bool = False

    def set_exception_handler(self, handler: ExceptionHandler):
        """Set the global exception handler for this scheduler."""
        self.exception_handler = handler

    def set_exception_callback(self, callback: Optional[Callable[[Job, Exception, str], None]]):
        """Set the global exception callback for this scheduler."""
        self.exception_callback = callback

    def start_heartbeat(self):
        """Start the scheduler heartbeat monitoring."""
        if self._heartbeat_thread is None or not self._heartbeat_thread.is_alive():
            self._stop_heartbeat = False
            self._heartbeat_thread = threading.Thread(target=self._heartbeat_monitor, daemon=True)
            self._heartbeat_thread.start()

    def stop_heartbeat(self):
        """Stop the scheduler heartbeat monitoring."""
        self._stop_heartbeat = True
        if self._heartbeat_thread is not None:
            self._heartbeat_thread.join(timeout=1)

    def _heartbeat_monitor(self):
        """Monitor the scheduler's heartbeat to ensure it's still running."""
        while not self._stop_heartbeat:
            current_time = datetime.datetime.now()
            if self.last_heartbeat is None:
                self.last_heartbeat = current_time
            elif (current_time - self.last_heartbeat).total_seconds() > self.heartbeat_interval * 2:
                logger.warning("Scheduler heartbeat missed - potential deadlock or long-running job detected")
                # Attempt to recover by checking jobs
                self._check_and_recover_jobs()
            time.sleep(self.heartbeat_interval)

    def _check_and_recover_jobs(self):
        """Check for stuck jobs and attempt recovery."""
        current_time = datetime.datetime.now()
        for job in self.jobs:
            if job.is_running and job.last_run_start_time:
                run_duration = (current_time - job.last_run_start_time).total_seconds()
                if run_duration > job.max_running_time * 2:
                    logger.error(f"Job {job} appears to be stuck (running for {run_duration:.2f}s)")
                    # Forcibly mark the job as not running to allow rescheduling
                    job.is_running = False

    def _run_job(self, job: "Job") -> None:
        try:
            ret = job.run()
            if isinstance(ret, CancelJob) or ret is CancelJob:
                self.cancel_job(job)
            elif isinstance(ret, FrozenJob) or ret is FrozenJob:
                logger.info(f"Job {job} has been frozen temporarily")
        except Exception as e:
            logger.exception(f"Unexpected error in scheduler while running job {job}: {e}")
        finally:
            # Update heartbeat
            self.last_heartbeat = datetime.datetime.now()

    def run_pending(self) -> None:
        """
        Run all jobs that are scheduled to run.

        Please note that it is *intended behavior that run_pending()
        does not run missed jobs*. For example, if you've registered a job
        that should run every minute and you only call run_pending()
        in one hour increments then your job won't be run 60 times in
        between but only once.
        """
        runnable_jobs = (job for job in self.jobs if job.should_run)
        for job in sorted(runnable_jobs):
            self._run_job(job)

    def run_all(self, delay_seconds: int = 0) -> None:
        """
        Run all jobs regardless if they are scheduled to run or not.

        A delay of `delay` seconds is added between each job. This helps
        distribute system load generated by the jobs more evenly
        over time.

        :param delay_seconds: A delay added between every executed job
        """
        logger.debug(
            "Running *all* %i jobs with %is delay in between",
            len(self.jobs),
            delay_seconds,
        )
        for job in self.jobs[:]:
            self._run_job(job)
            time.sleep(delay_seconds)

    def get_jobs(self, tag: Optional[Hashable] = None) -> List["Job"]:
        """
        Gets scheduled jobs marked with the given tag, or all jobs
        if tag is omitted.

        :param tag: An identifier used to identify a subset of
                    jobs to retrieve
        """
        if tag is None:
            return self.jobs[:]
        else:
            return [job for job in self.jobs if tag in job.tags]

    def clear(self, tag: Optional[Hashable] = None) -> None:
        """
        Deletes scheduled jobs marked with the given tag, or all jobs
        if tag is omitted.

        :param tag: An identifier used to identify a subset of
                    jobs to delete
        """
        if tag is None:
            logger.debug("Deleting *all* jobs")
            del self.jobs[:]
        else:
            logger.debug('Deleting all jobs tagged "%s"', tag)
            self.jobs[:] = (job for job in self.jobs if tag not in job.tags)

    def cancel_job(self, job: "Job") -> None:
        """
        Delete a scheduled job.

        :param job: The job to be unscheduled
        """
        try:
            logger.debug('Cancelling job "%s"', str(job))
            self.jobs.remove(job)
        except ValueError:
            logger.debug('Cancelling not-scheduled job "%s"', str(job))

    def every(self, interval: int = 1) -> "Job":
        """
        Schedule a new periodic job.

        :param interval: A quantity of a certain time unit
        :return: An unconfigured :class:`Job <Job>`
        """
        job = Job(interval, self)
        return job

    def get_next_run(
        self, tag: Optional[Hashable] = None
    ) -> Optional[datetime.datetime]:
        """
        Datetime when the next job should run.

        :param tag: Filter the next run for the given tag parameter

        :return: A :class:`~datetime.datetime` object
                 or None if no jobs scheduled
        """
        if not self.jobs:
            return None
        jobs_filtered = self.get_jobs(tag)
        if not jobs_filtered:
            return None
        return min(jobs_filtered).next_run

    next_run = property(get_next_run)

    @property
    def idle_seconds(self) -> Optional[float]:
        """
        :return: Number of seconds until
                 :meth:`next_run <Scheduler.next_run>`
                 or None if no jobs are scheduled
        """
        if not self.next_run:
            return None
        return (self.next_run - datetime.datetime.now()).total_seconds()


class Job:
    """
    A periodic job as used by :class:`Scheduler`.

    :param interval: A quantity of a certain time unit
    :param scheduler: The :class:`Scheduler <Scheduler>` instance that
                      this job will register itself with once it has
                      been fully configured in :meth:`Job.do()`.

    Every job runs at a given fixed time interval that is defined by:

    * a :meth:`time unit <Job.second>`
    * a quantity of `time units` defined by `interval`

    A job is usually created and returned by :meth:`Scheduler.every`
    method, which also defines its `interval`.
    """

    def __init__(self, interval: int, scheduler: Optional[Scheduler] = None):
        self.interval: int = interval  # pause interval * unit between runs
        self.latest: Optional[int] = None  # upper limit to the interval
        self.job_func: Optional[functools.partial] = None  # the job job_func to run

        # time units, e.g. 'minutes', 'hours', ...
        self.unit: Optional[str] = None

        # optional time at which this job runs
        self.at_time: Optional[datetime.time] = None

        # optional time zone of the self.at_time field. Only relevant when at_time is not None
        self.at_time_zone = None

        # datetime of the last run
        self.last_run: Optional[datetime.datetime] = None

        # datetime of the next run
        self.next_run: Optional[datetime.datetime] = None

        # Weekday to run the job at. Only relevant when unit is 'weeks'.
        # For example, when asking 'every week on tuesday' the start_day is 'tuesday'.
        self.start_day: Optional[str] = None

        # optional time of final run
        self.cancel_after: Optional[datetime.datetime] = None

        self.tags: Set[Hashable] = set()  # unique set of tags for the job
        self.scheduler: Optional[Scheduler] = scheduler  # scheduler to register with

        # Exception handling configuration
        self.exception_handler: Optional[ExceptionHandler] = None
        self.exception_callback: Optional[Callable[[Job, Exception, str], None]] = None
        self.retry_count: int = 0  # Number of retries
        self.retry_delay: int = 0  # Seconds between retries
        self.max_retries: int = 0  # Maximum number of retries
        self.retry_on_exceptions: Tuple[Type[Exception], ...] = (Exception,)
        self.ignore_exceptions: Tuple[Type[Exception], ...] = ()
        self.fail_fast: bool = False  # If True, raise exception immediately
        self.max_running_time: int = 0  # Maximum allowed running time in seconds (0 = no limit)

        # Circuit breaker configuration
        self.circuit_breaker_enabled: bool = False
        self.circuit_breaker_threshold: int = 5  # Consecutive failures before breaking
        self.circuit_breaker_timeout: int = 60  # Seconds before trying again
        self.circuit_breaker_state: str = "closed"  # closed, open, half-open
        self.circuit_breaker_last_open: Optional[datetime.datetime] = None

        # Job state
        self.is_running: bool = False
        self.last_run_start_time: Optional[datetime.datetime] = None
        self.exception_stats: ExceptionStats = ExceptionStats()

        # Frozen state
        self.frozen: bool = False
        self.freeze_until: Optional[datetime.datetime] = None

    def __lt__(self, other) -> bool:
        """
        PeriodicJobs are sortable based on the scheduled time they
        run next.
        """
        return self.next_run < other.next_run

    def __str__(self) -> str:
        if hasattr(self.job_func, "__name__"):
            job_func_name = self.job_func.__name__  # type: ignore
        else:
            job_func_name = repr(self.job_func)

        return ("Job(interval={}, unit={}, do={}, args={}, kwargs={}, retries={}/{}, max_running_time={}s, circuit_breaker={})").format(
            self.interval,
            self.unit,
            job_func_name,
            "()" if self.job_func is None else self.job_func.args,
            "{}" if self.job_func is None else self.job_func.keywords,
            self.retry_count,
            self.max_retries,
            self.max_running_time,
            "enabled" if self.circuit_breaker_enabled else "disabled",
        )

    def __repr__(self):
        def format_time(t):
            return t.strftime("%Y-%m-%d %H:%M:%S") if t else "[never]"

        def is_repr(j):
            return not isinstance(j, Job)

        timestats = "(last run: %s, next run: %s)" % (
            format_time(self.last_run),
            format_time(self.next_run),
        )

        if hasattr(self.job_func, "__name__"):
            job_func_name = self.job_func.__name__
        else:
            job_func_name = repr(self.job_func)

        if self.job_func is not None:
            args = [repr(x) if is_repr(x) else str(x) for x in self.job_func.args]
            kwargs = ["%s=%s" % (k, repr(v)) for k, v in self.job_func.keywords.items()]
            call_repr = job_func_name + "(" + ", ".join(args + kwargs) + ")"
        else:
            call_repr = "[None]"

        if self.at_time is not None:
            return "Every %s %s at %s do %s %s" % (
                self.interval,
                self.unit[:-1] if self.interval == 1 else self.unit,
                self.at_time,
                call_repr,
                timestats,
            )
        else:
            fmt = (
                "Every %(interval)s "
                + ("to %(latest)s " if self.latest is not None else "")
                + "%(unit)s do %(call_repr)s %(timestats)s"
            )

            return fmt % dict(
                interval=self.interval,
                latest=self.latest,
                unit=(self.unit[:-1] if self.interval == 1 else self.unit),
                call_repr=call_repr,
                timestats=timestats,
            )

    @property
    def second(self):
        if self.interval != 1:
            raise IntervalError("Use seconds instead of second")
        return self.seconds

    @property
    def seconds(self):
        self.unit = "seconds"
        return self

    @property
    def minute(self):
        if self.interval != 1:
            raise IntervalError("Use minutes instead of minute")
        return self.minutes

    @property
    def minutes(self):
        self.unit = "minutes"
        return self

    @property
    def hour(self):
        if self.interval != 1:
            raise IntervalError("Use hours instead of hour")
        return self.hours

    @property
    def hours(self):
        self.unit = "hours"
        return self

    @property
    def day(self):
        if self.interval != 1:
            raise IntervalError("Use days instead of day")
        return self.days

    @property
    def days(self):
        self.unit = "days"
        return self

    @property
    def week(self):
        if self.interval != 1:
            raise IntervalError("Use weeks instead of week")
        return self.weeks

    @property
    def weeks(self):
        self.unit = "weeks"
        return self

    @property
    def monday(self):
        if self.interval != 1:
            raise IntervalError(
                "Scheduling .monday() jobs is only allowed for weekly jobs. "
                "Using .monday() on a job scheduled to run every 2 or more weeks "
                "is not supported."
            )
        self.start_day = "monday"
        return self.weeks

    @property
    def tuesday(self):
        if self.interval != 1:
            raise IntervalError(
                "Scheduling .tuesday() jobs is only allowed for weekly jobs. "
                "Using .tuesday() on a job scheduled to run every 2 or more weeks "
                "is not supported."
            )
        self.start_day = "tuesday"
        return self.weeks

    @property
    def wednesday(self):
        if self.interval != 1:
            raise IntervalError(
                "Scheduling .wednesday() jobs is only allowed for weekly jobs. "
                "Using .wednesday() on a job scheduled to run every 2 or more weeks "
                "is not supported."
            )
        self.start_day = "wednesday"
        return self.weeks

    @property
    def thursday(self):
        if self.interval != 1:
            raise IntervalError(
                "Scheduling .thursday() jobs is only allowed for weekly jobs. "
                "Using .thursday() on a job scheduled to run every 2 or more weeks "
                "is not supported."
            )
        self.start_day = "thursday"
        return self.weeks

    @property
    def friday(self):
        if self.interval != 1:
            raise IntervalError(
                "Scheduling .friday() jobs is only allowed for weekly jobs. "
                "Using .friday() on a job scheduled to run every 2 or more weeks "
                "is not supported."
            )
        self.start_day = "friday"
        return self.weeks

    @property
    def saturday(self):
        if self.interval != 1:
            raise IntervalError(
                "Scheduling .saturday() jobs is only allowed for weekly jobs. "
                "Using .saturday() on a job scheduled to run every 2 or more weeks "
                "is not supported."
            )
        self.start_day = "saturday"
        return self.weeks

    @property
    def sunday(self):
        if self.interval != 1:
            raise IntervalError(
                "Scheduling .sunday() jobs is only allowed for weekly jobs. "
                "Using .sunday() on a job scheduled to run every 2 or more weeks "
                "is not supported."
            )
        self.start_day = "sunday"
        return self.weeks

    def tag(self, *tags: Hashable):
        """
        Tags the job with one or more unique identifiers.

        Tags must be hashable. Duplicate tags are discarded.

        :param tags: A unique list of ``Hashable`` tags.
        :return: The invoked job instance
        """
        if not all(isinstance(tag, Hashable) for tag in tags):
            raise TypeError("Tags must be hashable")
        self.tags.update(tags)
        return self

    # Exception handling configuration methods
    def on_exception(self, handler: ExceptionHandler):
        """Set a custom exception handler for this job."""
        self.exception_handler = handler
        return self

    def on_exception_callback(self, callback: Callable[[Job, Exception, str], None]):
        """Set a custom exception callback for this job."""
        self.exception_callback = callback
        return self

    def retry(self, max_retries: int = 3, delay: int = 1):
        """Configure retry mechanism for this job."""
        self.max_retries = max_retries
        self.retry_delay = delay
        return self

    def retry_on(self, *exceptions: Type[Exception]):
        """Set which exceptions should trigger a retry."""
        self.retry_on_exceptions = exceptions
        return self

    def ignore_exceptions(self, *exceptions: Type[Exception]):
        """Set which exceptions should be ignored (no retry)."""
        self.ignore_exceptions = exceptions
        return self

    def fail_fast(self):
        """Configure the job to raise exceptions immediately (no retry)."""
        self.fail_fast = True
        return self

    def timeout(self, seconds: int):
        """Set maximum running time for this job in seconds."""
        self.max_running_time = seconds
        return self

    # Circuit breaker configuration methods
    def circuit_breaker(self, threshold: int = 5, timeout: int = 60):
        """Enable circuit breaker for this job."""
        self.circuit_breaker_enabled = True
        self.circuit_breaker_threshold = threshold
        self.circuit_breaker_timeout = timeout
        return self

    def disable_circuit_breaker(self):
        """Disable circuit breaker for this job."""
        self.circuit_breaker_enabled = False
        self.circuit_breaker_state = "closed"
        return self

    # Job state methods
    def is_frozen(self) -> bool:
        """Check if the job is currently frozen."""
        if not self.frozen:
            return False
        if self.freeze_until and datetime.datetime.now() >= self.freeze_until:
            self.frozen = False
            self.freeze_until = None
            return False
        return True

    def thaw(self):
        """Thaw a frozen job immediately."""
        self.frozen = False
        self.freeze_until = None
        return self

    def get_exception_stats(self) -> ExceptionStats:
        """Get exception statistics for this job."""
        return self.exception_stats

    def at(self, time_str: str, tz: Optional[str] = None):
        """
        Specify a particular time that the job should be run at.

        :param time_str: A string in one of the following formats:

            - For daily jobs -> `HH:MM:SS` or `HH:MM`
            - For hourly jobs -> `MM:SS` or `:MM`
            - For minute jobs -> `:SS`

            The format must make sense given how often the job is
            repeating; for example, a job that repeats every minute
            should not be given a string in the form `HH:MM:SS`. The
            difference between `:MM` and `:SS` is inferred from the
            selected time-unit (e.g. `every().hour.at(':30')` vs.
            `every().minute.at(':30')`).

        :param tz: The timezone that this timestamp refers to. Can be
            a string that can be parsed by pytz.timezone(), or a pytz.BaseTzInfo object

        :return: The invoked job instance
        """
        if self.unit not in ("days", "hours", "minutes") and not self.start_day:
            raise ScheduleValueError(
                "Invalid unit (valid units are `days`, `hours`, and `minutes`)"
            )

        if tz is not None:
            import pytz

            if isinstance(tz, str):
                self.at_time_zone = pytz.timezone(tz)  # type: ignore
            elif isinstance(tz, pytz.BaseTzInfo):
                self.at_time_zone = tz
            else:
                raise ScheduleValueError(
                    "Timezone must be string or pytz.timezone object"
                )

        if not isinstance(time_str, str):
            raise TypeError("at() should be passed a string")
        if self.unit == "days" or self.start_day:
            if not re.match(r"^[0-2]\d:[0-5]\d(:[0-5]\d)?$", time_str):
                raise ScheduleValueError(
                    "Invalid time format for a daily job (valid format is HH:MM(:SS)?)"
                )
        if self.unit == "hours":
            if not re.match(r"^([0-5]\d)?:[0-5]\d$", time_str):
                raise ScheduleValueError(
                    "Invalid time format for an hourly job (valid format is (MM)?:SS)"
                )

        if self.unit == "minutes":
            if not re.match(r"^:[0-5]\d$", time_str):
                raise ScheduleValueError(
                    "Invalid time format for a minutely job (valid format is :SS)"
                )
        time_values = time_str.split(":")
        hour: Union[str, int]
        minute: Union[str, int]
        second: Union[str, int]
        if len(time_values) == 3:
            hour, minute, second = time_values
        elif len(time_values) == 2 and self.unit == "minutes":
            hour = 0
            minute = 0
            _, second = time_values
        elif len(time_values) == 2 and self.unit == "hours" and len(time_values[0]):
            hour = 0
            minute, second = time_values
        else:
            hour, minute = time_values
            second = 0
        if self.unit == "days" or self.start_day:
            hour = int(hour)
            if not (0 <= hour <= 23):
                raise ScheduleValueError(
                    "Invalid number of hours ({} is not between 0 and 23)"
                )
        elif self.unit == "hours":
            hour = 0
        elif self.unit == "minutes":
            hour = 0
            minute = 0
        hour = int(hour)
        minute = int(minute)
        second = int(second)
        self.at_time = datetime.time(hour, minute, second)
        return self

    def to(self, latest: int):
        """
        Schedule the job to run at an irregular (randomized) interval.

        The job's interval will randomly vary from the value given
        to  `every` to `latest`. The range defined is inclusive on
        both ends. For example, `every(A).to(B).seconds` executes
        the job function every N seconds such that A <= N <= B.

        :param latest: Maximum interval between randomized job runs
        :return: The invoked job instance
        """
        self.latest = latest
        return self

    def until(
        self,
        until_time: Union[datetime.datetime, datetime.timedelta, datetime.time, str],
    ):
        """
        Schedule job to run until the specified moment.

        The job is canceled whenever the next run is calculated and it turns out the
        next run is after the until_time. The job is also canceled right before it runs,
        if the current time is after until_time. This latter case can happen when the
        the job was scheduled to run before until_time, but runs after until_time.

        If until_time is a moment in the past, ScheduleValueError is thrown.

        :param until_time: A moment in the future representing the latest time a job can
           be run. If only a time is supplied, the date is set to today.
           The following formats are accepted:

           - datetime.datetime
           - datetime.timedelta
           - datetime.time
           - String in one of the following formats: "%Y-%m-%d %H:%M:%S",
             "%Y-%m-%d %H:%M", "%Y-%m-%d", "%H:%M:%S", "%H:%M"
             as defined by strptime() behaviour. If an invalid string format is passed,
             ScheduleValueError is thrown.

        :return: The invoked job instance
        """

        if isinstance(until_time, datetime.datetime):
            self.cancel_after = until_time
        elif isinstance(until_time, datetime.timedelta):
            self.cancel_after = datetime.datetime.now() + until_time
        elif isinstance(until_time, datetime.time):
            self.cancel_after = datetime.datetime.combine(
                datetime.datetime.now(), until_time
            )
        elif isinstance(until_time, str):
            cancel_after = self._decode_datetimestr(
                until_time,
                [
                    "%Y-%m-%d %H:%M:%S",
                    "%Y-%m-%d %H:%M",
                    "%Y-%m-%d",
                    "%H:%M:%S",
                    "%H:%M",
                ],
            )
            if cancel_after is None:
                raise ScheduleValueError("Invalid string format for until()")
            if "-" not in until_time:
                # the until_time is a time-only format. Set the date to today
                now = datetime.datetime.now()
                cancel_after = cancel_after.replace(
                    year=now.year, month=now.month, day=now.day
                )
            self.cancel_after = cancel_after
        else:
            raise TypeError(
                "until() takes a string, datetime.datetime, datetime.timedelta, "
                "datetime.time parameter"
            )
        if self.cancel_after < datetime.datetime.now():
            raise ScheduleValueError(
                "Cannot schedule a job to run until a time in the past"
            )
        return self

    def do(self, job_func: Callable, *args, **kwargs):
        """
        Specifies the job_func that should be called every time the
        job runs.

        Any additional arguments are passed on to job_func when
        the job runs.

        :param job_func: The function to be scheduled
        :return: The invoked job instance
        """
        self.job_func = functools.partial(job_func, *args, **kwargs)
        functools.update_wrapper(self.job_func, job_func)
        self._schedule_next_run()
        if self.scheduler is None:
            raise ScheduleError(
                "Unable to a add job to schedule. "
                "Job is not associated with an scheduler"
            )
        self.scheduler.jobs.append(self)
        return self

    @property
    def should_run(self) -> bool:
        """
        :return: ``True`` if the job should be run now.
        """
        assert self.next_run is not None, "must run _schedule_next_run before"
        return datetime.datetime.now() >= self.next_run

    def run(self):
        """        Run the job with enhanced exception handling, retry mechanism, and timeout control.        If the job's deadline is reached (configured using .until()), the job is not        run and CancelJob is returned immediately. If the next scheduled run exceeds        the job's deadline, CancelJob is returned after the execution. In this latter        case CancelJob takes priority over any other returned value.

        :return: The return value returned by the `job_func`, or CancelJob if the job's                 deadline is reached, or FrozenJob if the job is frozen due to failures.

        """
        current_time = datetime.datetime.now()
        ret = None
        exception = None
        stack_trace = None
        
        if self._is_overdue(current_time):
            logger.debug("Cancelling job %s", self)
            return CancelJob

        # Check if job is frozen
        if self.frozen and self.freeze_until and current_time < self.freeze_until:
            logger.debug("Skipping frozen job %s until %s", self, self.freeze_until)
            return
        elif self.frozen:
            # Thaw the job
            self.frozen = False
            self.freeze_until = None
            logger.info("Job %s has been thawed", self)

        # Check circuit breaker
        if not self._should_execute():
            logger.debug("Circuit breaker is open for job %s", self)
            # Check if we should transition to half-open state
            if self._should_try_again():
                logger.info("Circuit breaker transitioning to half-open for job %s", self)
                self.circuit_breaker_state = "half-open"
            else:
                return

        logger.debug("Running job %s", self)
        self.is_running = True
        self.last_run_start_time = current_time
        execution_start_time = time.time()

        try:
            if self.max_running_time > 0:
                # Run with timeout
                ret = self._run_with_timeout(self.max_running_time)
            else:
                # Run without timeout
                ret = self.job_func()

            # Calculate execution time
            execution_time = time.time() - execution_start_time
            
            # Job executed successfully
            self._on_success(execution_time)
            self.last_run = datetime.datetime.now()
            self._schedule_next_run()

        except Exception as e:
            exception = e
            execution_time = time.time() - execution_start_time
            
            # Capture stack trace - use pre-captured one if available (from timeout)
            import traceback
            stack_trace = getattr(e, '__stack_trace__', None) or traceback.format_exc()
            
            self._on_failure(e, stack_trace, execution_time)

            # Handle retry
            if self._should_retry(e):
                logger.info(f"Retrying job {self} after {self.retry_delay} seconds (attempt {self.retry_count}/{self.max_retries})")
                time.sleep(self.retry_delay)
                self.retry_count += 1
                return self.run()  # Recursive retry
            else:
                # Check if we should freeze the job
                if self.exception_stats.consecutive_failures >= self.circuit_breaker_threshold:
                    self._freeze_job()
                    return FrozenJob

                # Re-raise if fail_fast is True
                if self.fail_fast:
                    raise JobExecutionError(f"Job {self} failed", e) from e

        finally:
            self.is_running = False
            self.last_run_start_time = None

            # Call exception callback if an exception occurred
            if exception is not None:
                self._call_exception_callback(exception, stack_trace)

        if self._is_overdue(self.next_run):
            logger.debug("Cancelling job %s", self)
            return CancelJob
        return ret

    def _run_with_timeout(self, timeout: int):
        """Run the job with timeout control."""
        result = None
        exception = None
        stack_trace = None

        def target():
            nonlocal result, exception, stack_trace
            try:
                result = self.job_func()
            except Exception as e:
                exception = e
                import traceback
                stack_trace = traceback.format_exc()

        thread = threading.Thread(target=target)
        thread.daemon = True
        thread.start()
        thread.join(timeout)

        if thread.is_alive():
            raise JobTimeoutError(f"Job {self} timed out after {timeout} seconds")
        if exception is not None:
            # Attach stack trace to exception for better debugging
            if stack_trace:
                setattr(exception, '__stack_trace__', stack_trace)
            raise exception
        return result

    def _on_success(self, execution_time):
        """Handle job success."""
        self.exception_stats.reset_consecutive_failures()
        self.exception_stats.record_execution_time(execution_time)
        self.retry_count = 0
        # Reset circuit breaker
        if self.circuit_breaker_state != "closed":
            logger.info(f"Circuit breaker reset to closed for job {self}")
            self.circuit_breaker_state = "closed"
        logger.info(f"Job {self} executed successfully in {execution_time:.4f} seconds")

    def _on_failure(self, exception: Exception, stack_trace=None, execution_time=None):
        """Handle job failure."""
        self.exception_stats.record_exception(exception, stack_trace)
        if execution_time is not None:
            self.exception_stats.record_execution_time(execution_time)
        
        # Update circuit breaker state
        if self.circuit_breaker_enabled:
            if self.circuit_breaker_state == "closed":
                if self.exception_stats.consecutive_failures >= self.circuit_breaker_threshold:
                    logger.warning(f"Circuit breaker opened for job {self}")
                    self.circuit_breaker_state = "open"
                    self.circuit_breaker_last_open = datetime.datetime.now()
            elif self.circuit_breaker_state == "half-open":
                # Failed in half-open state, go back to open
                logger.warning(f"Job {self} failed in half-open state, circuit breaker re-opened")
                self.circuit_breaker_state = "open"
                self.circuit_breaker_last_open = datetime.datetime.now()

        # Log exception with more details
        error_msg = f"Job {self} failed with exception: {type(exception).__name__}: {exception}"
        if execution_time is not None:
            error_msg += f" (execution time: {execution_time:.4f} seconds)"
        if stack_trace:
            error_msg += f"\nStack trace:\n{stack_trace}"
        logger.error(error_msg)
        
        # Call exception handler
        handler = self.exception_handler or (self.scheduler.exception_handler if self.scheduler else default_exception_handler)
        handler.handle_exception(self, exception, stack_trace)

    def _should_retry(self, exception: Exception) -> bool:
        """Determine if the job should be retried."""
        if self.max_retries <= 0 or self.retry_count >= self.max_retries:
            return False
        
        # Check if exception is in ignore list
        if any(isinstance(exception, ignored_type) for ignored_type in self.ignore_exceptions):
            return False
        
        # Check if exception is in retry list
        return any(isinstance(exception, retry_type) for retry_type in self.retry_on_exceptions)

    def _should_execute(self) -> bool:
        """Determine if the job should be executed based on circuit breaker state."""
        if not self.circuit_breaker_enabled:
            return True
        
        if self.circuit_breaker_state == "closed":
            return True
        elif self.circuit_breaker_state == "half-open":
            return True
        elif self.circuit_breaker_state == "open":
            return False
        
        return True

    def _should_try_again(self) -> bool:
        """Determine if we should try executing the job again (circuit breaker)."""
        if not self.circuit_breaker_enabled or self.circuit_breaker_state != "open":
            return False
        
        if self.circuit_breaker_last_open is None:
            return True
        
        elapsed = (datetime.datetime.now() - self.circuit_breaker_last_open).total_seconds()
        return elapsed >= self.circuit_breaker_timeout

    def _freeze_job(self):
        """Freeze the job temporarily due to excessive failures."""
        freeze_duration = self.circuit_breaker_timeout * (2 ** (self.exception_stats.consecutive_failures // self.circuit_breaker_threshold - 1))
        self.freeze_until = datetime.datetime.now() + datetime.timedelta(seconds=freeze_duration)
        self.frozen = True
        logger.warning(f"Job {self} frozen for {freeze_duration} seconds due to {self.exception_stats.consecutive_failures} consecutive failures")

    def _call_exception_callback(self, exception: Exception, stack_trace=None):
        """Call the exception callback if configured."""
        callback = self.exception_callback or (self.scheduler.exception_callback if self.scheduler else None)
        if callback is not None:
            try:
                callback(self, exception, stack_trace)
            except Exception as callback_exception:
                logger.exception(f"Exception callback for job {self} raised an exception: {callback_exception}")

    def _schedule_next_run(self) -> None:
        """
        Compute the instant when this job should run next.
        """
        if self.unit not in ("seconds", "minutes", "hours", "days", "weeks"):
            raise ScheduleValueError(
                "Invalid unit (valid units are `seconds`, `minutes`, `hours`, "
                "`days`, and `weeks`)"
            )
        if self.latest is not None:
            if not (self.latest >= self.interval):
                raise ScheduleError("`latest` is greater than `interval`")
            interval = random.randint(self.interval, self.latest)
        else:
            interval = self.interval

        # Do all computation in the context of the requested timezone
        now = datetime.datetime.now(self.at_time_zone)

        next_run = now

        if self.start_day is not None:
            if self.unit != "weeks":
                raise ScheduleValueError("`unit` should be 'weeks'")
            next_run = _move_to_next_weekday(next_run, self.start_day)

        if self.at_time is not None:
            next_run = self._move_to_at_time(next_run)

        period = datetime.timedelta(**{self.unit: interval})
        next_run += period

        while next_run <= now:
            next_run += period

        next_run = self._correct_utc_offset(
            next_run, fixate_time=(self.at_time is not None)
        )

        # To keep the api consistent with older versions, we have to set the 'next_run' to a naive timestamp in the local timezone.
        # Because we want to stay backwards compatible with older versions.
        if self.at_time_zone is not None:
            # Convert back to the local timezone
            next_run = next_run.astimezone()

            next_run = next_run.replace(tzinfo=None)

        self.next_run = next_run

    def _move_to_at_time(self, moment: datetime.datetime) -> datetime.datetime:
        """
        Takes a datetime and moves the time-component to the job's at_time.
        """
        if self.at_time is None:
            return moment

        kwargs = {"second": self.at_time.second, "microsecond": 0}

        if self.unit == "days" or self.start_day is not None:
            kwargs["hour"] = self.at_time.hour

        if self.unit in ["days", "hours"] or self.start_day is not None:
            kwargs["minute"] = self.at_time.minute

        moment = moment.replace(**kwargs)  # type: ignore

        # When we set the time elements, we might end up in a different UTC-offset than the current offset.
        # This happens when we cross into or out of daylight saving time.
        moment = self._correct_utc_offset(moment, fixate_time=True)

        return moment

    def _correct_utc_offset(
        self, moment: datetime.datetime, fixate_time: bool
    ) -> datetime.datetime:
        """
        Given a datetime, corrects any mistakes in the utc offset.
        This is similar to pytz' normalize, but adds the ability to attempt
        keeping the time-component at the same hour/minute/second.
        """
        if self.at_time_zone is None:
            return moment
        # Normalize corrects the utc-offset to match the timezone
        # For example: When a date&time&offset does not exist within a timezone,
        # the normalization will change the utc-offset to where it is valid.
        # It does this while keeping the moment in time the same, by moving the
        # time component opposite of the utc-change.
        offset_before_normalize = moment.utcoffset()
        moment = self.at_time_zone.normalize(moment)
        offset_after_normalize = moment.utcoffset()

        if offset_before_normalize == offset_after_normalize:
            # There was no change in the utc-offset, datetime didn't change.
            return moment

        # The utc-offset and time-component has changed

        if not fixate_time:
            # No need to fixate the time.
            return moment

        offset_diff = offset_after_normalize - offset_before_normalize

        # Adjust the time to reset the date-time to have the same HH:mm components
        moment -= offset_diff

        # Check if moving the timestamp back by the utc-offset-difference made it end up
        # in a moment that does not exist within the current timezone/utc-offset
        re_normalized_offset = self.at_time_zone.normalize(moment).utcoffset()
        if re_normalized_offset != offset_after_normalize:
            # We ended up in a DST Gap. The requested 'at' time does not exist
            # within the current timezone/utc-offset. As a best effort, we will
            # schedule the job 1 offset later than possible.
            # For example, if 02:23 does not exist (because DST moves from 02:00
            # to 03:00), this will schedule the job at 03:23.
            moment += offset_diff
        return moment

    def _is_overdue(self, when: datetime.datetime):
        return self.cancel_after is not None and when > self.cancel_after

    def _decode_datetimestr(
        self, datetime_str: str, formats: List[str]
    ) -> Optional[datetime.datetime]:
        for f in formats:
            try:
                return datetime.datetime.strptime(datetime_str, f)
            except ValueError:
                pass
        return None


# The following methods are shortcuts for not having to
# create a Scheduler instance:

#: Default :class:`Scheduler <Scheduler>` object
default_scheduler = Scheduler()

#: Default :class:`Jobs <Job>` list
jobs = default_scheduler.jobs  # todo: should this be a copy, e.g. jobs()?


def every(interval: int = 1) -> Job:
    """Calls :meth:`every <Scheduler.every>` on the
    :data:`default scheduler instance <default_scheduler>`.
    """
    return default_scheduler.every(interval)


def run_pending() -> None:
    """Calls :meth:`run_pending <Scheduler.run_pending>` on the
    :data:`default scheduler instance <default_scheduler>`.
    """
    default_scheduler.run_pending()


def run_all(delay_seconds: int = 0) -> None:
    """Calls :meth:`run_all <Scheduler.run_all>` on the
    :data:`default scheduler instance <default_scheduler>`.
    """
    default_scheduler.run_all(delay_seconds=delay_seconds)


def get_jobs(tag: Optional[Hashable] = None) -> List[Job]:
    """Calls :meth:`get_jobs <Scheduler.get_jobs>` on the
    :data:`default scheduler instance <default_scheduler>`.
    """
    return default_scheduler.get_jobs(tag)


def clear(tag: Optional[Hashable] = None) -> None:
    """Calls :meth:`clear <Scheduler.clear>` on the
    :data:`default scheduler instance <default_scheduler>`.
    """
    default_scheduler.clear(tag)


def cancel_job(job: Job) -> None:
    """Calls :meth:`cancel_job <Scheduler.cancel_job>` on the
    :data:`default scheduler instance <default_scheduler>`.
    """
    default_scheduler.cancel_job(job)


def next_run(tag: Optional[Hashable] = None) -> Optional[datetime.datetime]:
    """Calls :meth:`next_run <Scheduler.next_run>` on the
    :data:`default scheduler instance <default_scheduler>`.
    """
    return default_scheduler.get_next_run(tag)


def idle_seconds() -> Optional[float]:
    """Calls :meth:`idle_seconds <Scheduler.idle_seconds>` on the
    :data:`default scheduler instance <default_scheduler>`.
    """
    return default_scheduler.idle_seconds


def repeat(job, *args, **kwargs):
    """
    Decorator to schedule a new periodic job.

    Any additional arguments are passed on to the decorated function
    when the job runs.

    :param job: a :class:`Jobs <Job>`
    """

    def _schedule_decorator(decorated_function):
        job.do(decorated_function, *args, **kwargs)
        return decorated_function

    return _schedule_decorator


def _move_to_next_weekday(moment: datetime.datetime, weekday: str):
    """
    Move the given timestamp to the nearest given weekday. May be this week
    or next week. If the timestamp is already at the given weekday, it is not
    moved.
    """
    weekday_index = _weekday_index(weekday)

    days_ahead = weekday_index - moment.weekday()
    if days_ahead < 0:
        # Target day already happened this week, move to next week
        days_ahead += 7
    return moment + datetime.timedelta(days=days_ahead)


def _weekday_index(day: str) -> int:
    weekdays = (
        "monday",
        "tuesday",
        "wednesday",
        "thursday",
        "friday",
        "saturday",
        "sunday",
    )
    if day not in weekdays:
        raise ScheduleValueError(
            "Invalid start day (valid start days are {})".format(weekdays)
        )
    return weekdays.index(day)
