"""Hybrid time window and event-based scheduling engine."""

import datetime
import re
import threading
import time
import logging
from typing import Dict, List, Optional, Set, Callable, Any, Union

logger = logging.getLogger("schedule.hybrid")


class TimeWindow:
    """Represents a time window rule."""
    
    def __init__(self, expression: str):
        self.expression = expression
        self.parsed = self._parse_expression(expression)
    
    def _parse_expression(self, expression: str) -> Dict[str, Any]:
        """Parse the time window expression."""
        # Enhanced Cron-like expression parser
        # Supports: "monthly last friday 18:00-20:00", "weekdays 9:00-18:00 every 2h"
        parsed = {
            "type": "time_window",
            "expression": expression
        }
        
        # Simple parsing for demonstration (to be enhanced)
        if "monthly last friday" in expression:
            parsed["frequency"] = "monthly"
            parsed["day"] = "last friday"
            parsed["time_range"] = "18:00-20:00"
        elif "weekdays" in expression:
            parsed["frequency"] = "daily"
            parsed["days"] = "weekdays"
            parsed["time_range"] = "9:00-18:00"
            parsed["interval"] = "2h"
        else:
            # Fall back to regular Cron parsing
            parsed["frequency"] = "cron"
        
        return parsed
    
    def is_active(self, now: Optional[datetime.datetime] = None) -> bool:
        """Check if the time window is active."""
        now = now or datetime.datetime.now()
        
        # Simple implementation for demonstration
        if self.parsed["frequency"] == "monthly" and self.parsed["day"] == "last friday":
            # Check if today is the last Friday of the month
            next_month = now.replace(day=28) + datetime.timedelta(days=4)
            last_day = next_month - datetime.timedelta(days=next_month.day)
            last_friday = last_day - datetime.timedelta(days=(last_day.weekday() - 4) % 7)
            
            if now.date() == last_friday.date():
                # Check time range 18:00-20:00
                return 18 <= now.hour < 20
        elif self.parsed["frequency"] == "daily" and self.parsed["days"] == "weekdays":
            # Check if today is a weekday (Monday-Friday)
            if 0 <= now.weekday() <= 4:
                # Check time range 9:00-18:00
                if 9 <= now.hour < 18:
                    # Check every 2 hours
                    return now.hour % 2 == 0 or now.hour == 9
        
        return False


class EventTrigger:
    """Represents an event trigger rule."""
    
    def __init__(self, event_type: str, condition: str, **kwargs):
        self.event_type = event_type
        self.condition = condition
        self.kwargs = kwargs
        self.listeners: List[Callable] = []
    
    def add_listener(self, listener: Callable):
        """Add an event listener."""
        self.listeners.append(listener)
    
    def remove_listener(self, listener: Callable):
        """Remove an event listener."""
        if listener in self.listeners:
            self.listeners.remove(listener)
    
    def trigger(self, event_data: Dict[str, Any]):
        """Trigger the event if condition is met."""
        if self._evaluate_condition(event_data):
            for listener in self.listeners:
                try:
                    listener(event_data)
                except Exception as e:
                    logger.error(f"Event listener error: {e}")
    
    def _evaluate_condition(self, event_data: Dict[str, Any]) -> bool:
        """Evaluate the event condition."""
        # Simple condition evaluation (to be enhanced with proper expression parsing)
        if self.event_type == "api_response" and self.condition == "value > threshold":
            value = event_data.get("value", 0)
            threshold = self.kwargs.get("threshold", 0)
            return value > threshold
        elif self.event_type == "file_system" and self.condition == "new_files > 10":
            new_files = event_data.get("new_files", 0)
            return new_files > 10
        
        return True


class RuleEngine:
    """Rule engine that evaluates combined time and event conditions."""
    
    def __init__(self):
        self.rules: List[Dict[str, Any]] = []
        self.event_triggers: Dict[str, EventTrigger] = {}
        self.time_window_check_thread = None
        self.running = False
    
    def start(self):
        """Start the rule engine."""
        self.running = True
        self.time_window_check_thread = threading.Thread(target=self._check_time_windows)
        self.time_window_check_thread.daemon = True
        self.time_window_check_thread.start()
        logger.info("Rule engine started")
    
    def stop(self):
        """Stop the rule engine."""
        self.running = False
        if self.time_window_check_thread:
            self.time_window_check_thread.join(timeout=5)
        logger.info("Rule engine stopped")
    
    def add_rule(self, rule_def: Dict[str, Any]):
        """Add a new rule."""
        # Rule definition example:
        # {
        #     "name": "rule1",
        #     "condition": "time_window('monthly last friday 18:00-20:00') AND event('api_response', 'value > 100')",
        #     "action": lambda: print("Rule triggered")
        # }
        self.rules.append(rule_def)
        logger.info(f"Rule added: {rule_def['name']}")
    
    def add_event_trigger(self, event_trigger: EventTrigger):
        """Add an event trigger."""
        self.event_triggers[event_trigger.event_type] = event_trigger
    
    def fire_event(self, event_type: str, event_data: Dict[str, Any]):
        """Fire an event."""
        if event_type in self.event_triggers:
            self.event_triggers[event_type].trigger(event_data)
            self._check_event_rules(event_type, event_data)
    
    def _check_time_windows(self):
        """Periodically check time windows."""
        while self.running:
            now = datetime.datetime.now()
            
            for rule in self.rules:
                if "time_window" in rule["condition"]:
                    # Extract time window expression (simplified)
                    tw_expr = re.search(r"time_window\('([^']+)'\)", rule["condition"])
                    if tw_expr:
                        time_window = TimeWindow(tw_expr.group(1))
                        if time_window.is_active(now):
                            # Check if there are additional event conditions
                            if "event" in rule["condition"]:
                                # Event conditions will be checked when events fire
                                pass
                            else:
                                # Only time window condition, trigger action
                                self._execute_action(rule)
            
            time.sleep(60)  # Check every minute
    
    def _check_event_rules(self, event_type: str, event_data: Dict[str, Any]):
        """Check rules when an event fires."""
        for rule in self.rules:
            if f"event('{event_type}'" in rule["condition"]:
                # Check if time window condition is also present
                if "time_window" in rule["condition"]:
                    # Extract time window expression
                    tw_expr = re.search(r"time_window\('([^']+)'\)", rule["condition"])
                    if tw_expr:
                        time_window = TimeWindow(tw_expr.group(1))
                        if time_window.is_active():
                            # Both conditions met, trigger action
                            self._execute_action(rule)
                else:
                    # Only event condition, trigger action
                    self._execute_action(rule)
    
    def _execute_action(self, rule: Dict[str, Any]):
        """Execute the rule action."""
        try:
            if callable(rule["action"]):
                rule["action"]()
            logger.info(f"Rule action executed: {rule['name']}")
        except Exception as e:
            logger.error(f"Rule action failed: {e}")


class HybridScheduler(schedule.Scheduler):
    """Hybrid scheduler that combines time-based and event-based scheduling."""
    
    def __init__(self):
        super().__init__()
        self.rule_engine = RuleEngine()
        self.event_triggers: Dict[str, EventTrigger] = {}
    
    def start(self):
        """Start the hybrid scheduler."""
        self.rule_engine.start()
        logger.info("Hybrid scheduler started")
    
    def stop(self):
        """Stop the hybrid scheduler."""
        self.rule_engine.stop()
        logger.info("Hybrid scheduler stopped")
    
    def add_rule(self, rule_def: Dict[str, Any]):
        """Add a hybrid rule."""
        self.rule_engine.add_rule(rule_def)
    
    def add_event_trigger(self, event_trigger: EventTrigger):
        """Add an event trigger."""
        self.rule_engine.add_event_trigger(event_trigger)
        self.event_triggers[event_trigger.event_type] = event_trigger
    
    def fire_event(self, event_type: str, event_data: Dict[str, Any]):
        """Fire an event."""
        self.rule_engine.fire_event(event_type, event_data)
    
    def run_pending(self):
        """Run pending jobs (both time-based and hybrid rules)."""
        super().run_pending()
        # Additional hybrid rule checks can be added here
