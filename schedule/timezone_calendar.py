"""Cross-timezone and complex calendar system support."""

import datetime
import logging
from typing import Dict, List, Optional, Set, Callable, Any, Union

logger = logging.getLogger("schedule.timezone_calendar")


class CalendarSystem:
    """Supported calendar systems."""
    GREGORIAN = "gregorian"
    LUNAR = "lunar"
    ISLAMIC = "islamic"


class HolidayLayer:
    """Holiday layer types."""
    BASE = "base"          # Country/region法定节假日
    CUSTOM = "custom"      # 企业/团队专属假期
    EXCEPTION = "exception" # 临时调整


class Holiday:
    """Represents a holiday."""
    
    def __init__(self, date: datetime.date, name: str, layer: str = HolidayLayer.BASE, calendar: str = CalendarSystem.GREGORIAN):
        self.date = date
        self.name = name
        self.layer = layer
        self.calendar = calendar
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert holiday to dictionary."""
        return {
            "date": self.date.isoformat(),
            "name": self.name,
            "layer": self.layer,
            "calendar": self.calendar
        }


class HolidaySystem:
    """Multi-layer holiday system."""
    
    def __init__(self):
        self.holidays: Dict[str, List[Holiday]] = {
            HolidayLayer.BASE: [],
            HolidayLayer.CUSTOM: [],
            HolidayLayer.EXCEPTION: []
        }
    
    def add_holiday(self, holiday: Holiday):
        """Add a holiday to the system."""
        if holiday.layer not in self.holidays:
            self.holidays[holiday.layer] = []
        self.holidays[holiday.layer].append(holiday)
    
    def remove_holiday(self, date: datetime.date, layer: str = HolidayLayer.BASE):
        """Remove a holiday from the system."""
        if layer in self.holidays:
            self.holidays[layer] = [h for h in self.holidays[layer] if h.date != date]
    
    def is_holiday(self, date: datetime.date, include_layers: Optional[List[str]] = None) -> bool:
        """Check if a date is a holiday."""
        include_layers = include_layers or [HolidayLayer.BASE, HolidayLayer.CUSTOM, HolidayLayer.EXCEPTION]
        
        for layer in include_layers:
            if layer in self.holidays:
                for holiday in self.holidays[layer]:
                    if holiday.date == date:
                        return True
        return False
    
    def is_working_day(self, date: datetime.date, workdays: Optional[List[int]] = None) -> bool:
        """Check if a date is a working day."""
        workdays = workdays or [0, 1, 2, 3, 4]  # Monday-Friday
        
        # Check if it's a weekend
        if date.weekday() not in workdays:
            return False
        
        # Check if it's a holiday
        return not self.is_holiday(date)


class CalendarConverter:
    """Converts dates between different calendar systems."""
    
    @staticmethod
    def convert(date: datetime.date, from_calendar: str, to_calendar: str) -> datetime.date:
        """Convert date between calendar systems."""
        if from_calendar == to_calendar:
            return date
        
        try:
            if from_calendar == CalendarSystem.GREGORIAN:
                if to_calendar == CalendarSystem.LUNAR:
                    solar = Solar(date.year, date.month, date.day)
                    lunar = Converter.Solar2Lunar(solar)
                    # Convert back to Gregorian for consistent date object
                    return Converter.Lunar2Solar(lunar).to_date()
                elif to_calendar == CalendarSystem.ISLAMIC:
                    hijri = Gregorian(date.year, date.month, date.day).to_hijri()
                    return Hijri(hijri.year, hijri.month, hijri.day).to_gregorian().to_datetime().date()
            
            elif from_calendar == CalendarSystem.LUNAR:
                if to_calendar == CalendarSystem.GREGORIAN:
                    lunar = Lunar(date.year, date.month, date.day)
                    solar = Converter.Lunar2Solar(lunar)
                    return solar.to_date()
            
            elif from_calendar == CalendarSystem.ISLAMIC:
                if to_calendar == CalendarSystem.GREGORIAN:
                    hijri = Hijri(date.year, date.month, date.day)
                    return hijri.to_gregorian().to_datetime().date()
        except Exception as e:
            logger.error(f"Calendar conversion failed: {e}")
            return date
        
        return date


class TimezoneManager:
    """Manages timezone-related operations."""
    
    @staticmethod
    def get_timezone(tz_str: str) -> pytz.timezone:
        """Get a timezone object from string."""
        return pytz.timezone(tz_str)
    
    @staticmethod
    def convert_time(time: datetime.datetime, from_tz: str, to_tz: str) -> datetime.datetime:
        """Convert time between timezones."""
        from_timezone = pytz.timezone(from_tz)
        to_timezone = pytz.timezone(to_tz)
        
        # Localize the time if it's naive
        if time.tzinfo is None:
            time = from_timezone.localize(time)
        
        return time.astimezone(to_timezone)
    
    @staticmethod
    def handle_dst_transition(time: datetime.datetime, timezone: str) -> datetime.datetime:
        """Handle DST transitions."""
        tz = pytz.timezone(timezone)
        
        try:
            # Try to normalize the time
            return tz.normalize(time)
        except pytz.NonExistentTimeError:
            # Handle non-existent time (spring forward)
            logger.warning(f"Non-existent time: {time} in timezone {timezone}, adjusting forward")
            return tz.normalize(time + datetime.timedelta(hours=1))
        except pytz.AmbiguousTimeError:
            # Handle ambiguous time (fall back)
            logger.warning(f"Ambiguous time: {time} in timezone {timezone}, using earlier offset")
            return tz.normalize(tz.localize(time, is_dst=True))
    
    @staticmethod
    def get_overlap_time_range(range1: Dict[str, str], range2: Dict[str, str]) -> Optional[Dict[str, str]]:
        """Get overlap between two time ranges in different timezones."""
        # range format: {"timezone": "America/New_York", "start": "09:00", "end": "17:00"}
        
        # Convert both ranges to UTC
        now = datetime.datetime.now()
        
        tz1 = pytz.timezone(range1["timezone"])
        tz2 = pytz.timezone(range2["timezone"])
        
        # Create datetime objects for today
        time1_start = datetime.datetime.strptime(range1["start"], "%H:%M").time()
        time1_end = datetime.datetime.strptime(range1["end"], "%H:%M").time()
        time2_start = datetime.datetime.strptime(range2["start"], "%H:%M").time()
        time2_end = datetime.datetime.strptime(range2["end"], "%H:%M").time()
        
        dt1_start = tz1.localize(datetime.datetime.combine(now.date(), time1_start))
        dt1_end = tz1.localize(datetime.datetime.combine(now.date(), time1_end))
        dt2_start = tz2.localize(datetime.datetime.combine(now.date(), time2_start))
        dt2_end = tz2.localize(datetime.datetime.combine(now.date(), time2_end))
        
        # Convert to UTC
        utc1_start = dt1_start.astimezone(pytz.utc)
        utc1_end = dt1_end.astimezone(pytz.utc)
        utc2_start = dt2_start.astimezone(pytz.utc)
        utc2_end = dt2_end.astimezone(pytz.utc)
        
        # Calculate overlap
        overlap_start = max(utc1_start, utc2_start)
        overlap_end = min(utc1_end, utc2_end)
        
        if overlap_start < overlap_end:
            # Return overlap in UTC
            return {
                "timezone": "UTC",
                "start": overlap_start.strftime("%H:%M"),
                "end": overlap_end.strftime("%H:%M")
            }
        
        return None


class ComplexScheduler:
    """Scheduler with complex calendar and timezone support."""
    
    def __init__(self):
        self.holiday_system = HolidaySystem()
        self.timezone_manager = TimezoneManager()
        self.calendar_converter = CalendarConverter()
        self.jobs: List[Dict[str, Any]] = []
    
    def add_job(self, job_func: Callable, schedule_def: Dict[str, Any]):
        """Add a job with complex scheduling rules."""
        # schedule_def example:
        # {
        #     "calendar": "gregorian",
        #     "timezone": "Asia/Shanghai",
        #     "time_window": "every weekday 9:00-18:00 every 2h",
        #     "exclude_holidays": True,
        #     "cross_timezone_conditions": [
        #         {"timezone": "America/New_York", "time": "09:00"}
        #     ]
        # }
        job = {
            "job_func": job_func,
            "schedule_def": schedule_def,
            "last_run": None,
            "next_run": None
        }
        self.jobs.append(job)
        self._calculate_next_run(job)
        logger.info("Complex job added")
    
    def _calculate_next_run(self, job: Dict[str, Any]):
        """Calculate next run time for a job."""
        schedule_def = job["schedule_def"]
        now = datetime.datetime.now(pytz.utc)
        
        # Handle calendar conversion
        if "calendar" in schedule_def and schedule_def["calendar"] != CalendarSystem.GREGORIAN:
            # Convert current time to target calendar
            gregorian_date = now.date()
            target_date = self.calendar_converter.convert(
                gregorian_date, 
                CalendarSystem.GREGORIAN, 
                schedule_def["calendar"]
            )
            logger.debug(f"Converted date: {gregorian_date} -> {target_date} ({schedule_def['calendar']})")
        
        # Handle timezone
        if "timezone" in schedule_def:
            tz = pytz.timezone(schedule_def["timezone"])
            local_time = now.astimezone(tz)
        else:
            tz = pytz.utc
            local_time = now
        
        # Check if today is a working day
        if schedule_def.get("exclude_holidays", False):
            if not self.holiday_system.is_working_day(local_time.date()):
                # Move to next day
                next_day = local_time + datetime.timedelta(days=1)
                job["next_run"] = tz.localize(datetime.datetime.combine(next_day.date(), datetime.time(0, 0))).astimezone(pytz.utc)
                return
        
        # Handle time window
        if "time_window" in schedule_def:
            time_window = schedule_def["time_window"]
            # Simple parsing for demonstration
            if "every weekday" in time_window and "every 2h" in time_window:
                # Check if current time is within 9:00-18:00
                if 9 <= local_time.hour < 18:
                    # Calculate next 2-hour interval
                    next_hour = ((local_time.hour // 2) + 1) * 2
                    if next_hour >= 18:
                        next_hour = 9
                        next_day = local_time + datetime.timedelta(days=1)
                    else:
                        next_day = local_time
                    
                    next_run_local = tz.localize(datetime.datetime.combine(next_day.date(), datetime.time(next_hour, 0)))
                    job["next_run"] = next_run_local.astimezone(pytz.utc)
                else:
                    # Next run at 9:00 next working day
                    next_day = local_time + datetime.timedelta(days=1)
                    while not self.holiday_system.is_working_day(next_day.date()):
                        next_day += datetime.timedelta(days=1)
                    next_run_local = tz.localize(datetime.datetime.combine(next_day.date(), datetime.time(9, 0)))
                    job["next_run"] = next_run_local.astimezone(pytz.utc)
        
        # Handle cross-timezone conditions
        if "cross_timezone_conditions" in schedule_def:
            for condition in schedule_def["cross_timezone_conditions"]:
                # Check if the condition is met in the specified timezone
                condition_tz = pytz.timezone(condition["timezone"])
                condition_time = datetime.datetime.strptime(condition["time"], "%H:%M").time()
                condition_now = now.astimezone(condition_tz)
                
                if condition_now.time() < condition_time:
                    # Condition not met yet today
                    condition_next = condition_tz.localize(datetime.datetime.combine(condition_now.date(), condition_time))
                    if job["next_run"] is None or condition_next < job["next_run"]:
                        job["next_run"] = condition_next.astimezone(pytz.utc)
                else:
                    # Condition not met today, check tomorrow
                    next_day = condition_now + datetime.timedelta(days=1)
                    condition_next = condition_tz.localize(datetime.datetime.combine(next_day.date(), condition_time))
                    if job["next_run"] is None or condition_next < job["next_run"]:
                        job["next_run"] = condition_next.astimezone(pytz.utc)
    
    def run_pending(self):
        """Run pending jobs."""
        now = datetime.datetime.now(pytz.utc)
        for job in self.jobs:
            if job["next_run"] and job["next_run"] <= now:
                try:
                    # Execute the job
                    job["job_func"]()
                    job["last_run"] = now
                    logger.info("Complex job executed")
                except Exception as e:
                    logger.error(f"Complex job failed: {e}")
                finally:
                    # Calculate next run time
                    self._calculate_next_run(job)
    
    def get_next_run(self) -> Optional[datetime.datetime]:
        """Get next run time for all jobs."""
        next_runs = [job["next_run"] for job in self.jobs if job["next_run"]]
        return min(next_runs) if next_runs else None
    
    @property
    def idle_seconds(self) -> Optional[float]:
        """Get seconds until next job runs."""
        next_run = self.get_next_run()
        if next_run:
            return (next_run - datetime.datetime.now(pytz.utc)).total_seconds()
        return None
