-- Retire the obsolete Execution qualifying-activity marker (issue #420).
--
-- last_qualifying_activity_at was the advisory F5 activity marker added by
-- migration 20261020000000: the last database-stamped instant the bound
-- Producer session showed genuine implementation activity while this
-- Execution was running. The watchdog-era machinery around it is retired:
-- the dedicated zero-argument qualifying subscription, the conditional
-- marker-advance write, and the public read-model exposure are removed.
-- No replacement watchdog, heartbeat, or liveness machinery is introduced.
--
-- The drop is forward-only and loses no workflow authority: the advisory
-- marker datum is intentionally discarded while the attempt history
-- (created_at/updated_at instants, status, implementation_result) is fully
-- preserved. No other column, table, constraint, index, or privilege
-- changes; the openorc schema remains locked to non-OpenOrc roles (no new
-- grants).
alter table openorc.executions
    drop column last_qualifying_activity_at;
