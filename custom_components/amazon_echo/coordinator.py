diff --git a/custom_components/amazon_echo/coordinator.py b/custom_components/amazon_echo/coordinator.py
index c833a16..74d743e 100644
--- a/custom_components/amazon_echo/coordinator.py
+++ b/custom_components/amazon_echo/coordinator.py
@@ -85,6 +85,11 @@ if TYPE_CHECKING:
 
 WRITE_SETTLE_SECONDS = 1.0
 PUSH_DEBOUNCE_SECONDS = 2.0
+# Voice requests get their own, faster path: read the history soon after the
+# push, and ask again while Amazon has not written the record yet.
+VOICE_PUSH_DELAY_SECONDS = 0.5
+VOICE_RETRY_DELAYS = (1.0, 2.0, 4.0)
+VOICE_RERUN_DELAYS = (1.0,)
 SLOW_CONCURRENCY = 4
 FAST_TIMEOUT_SECONDS = 90
 VOICE_AFTER_TEXT_SECONDS = 6
@@ -246,6 +251,8 @@ class AmazonEchoCoordinator(DataUpdateCoordinator[AmazonEchoData]):
         self._discovered: dict[str, str] = {}
         self._pending: set[tuple[str, str | None]] = set()
         self._last_voice = dt_util.utcnow()
+        self._voice_task: asyncio.Task[None] | None = None
+        self._voice_rerun = False
         self._push_debouncer = Debouncer(
             hass,
             LOGGER,
@@ -609,6 +616,10 @@ class AmazonEchoCoordinator(DataUpdateCoordinator[AmazonEchoData]):
                 data.settings.setdefault(device.serial, {})["equalizer"] = bands
 
         if refetch := PUSH_REFETCH.get(event.command):
+            if refetch == "voice":
+                self._async_schedule_voice_fetch()
+                self._async_pushed()
+                return
             if refetch == "media":
                 # an event that names no device is about whatever is playing
                 targets = (
@@ -683,11 +694,15 @@ class AmazonEchoCoordinator(DataUpdateCoordinator[AmazonEchoData]):
 
     async def _async_fetch_voice(
         self, data: AmazonEchoData | None = None, *, seed: bool = False
-    ) -> None:
+    ) -> bool:
         """Fire the voice events for interactions newer than the last one seen.
 
         With ``seed`` nothing is fired: the last interaction of the past week
         only tells which device was called last.
+
+        Returns:
+            True when at least one new interaction was fired.
+
         """
         data = data or self.data
         since = dt_util.utcnow() - LAST_CALLED_LOOKBACK if seed else self._last_voice
@@ -700,7 +715,8 @@ class AmazonEchoCoordinator(DataUpdateCoordinator[AmazonEchoData]):
         except AmazonEchoError as err:
             self._fetch_failed = True
             LOGGER.debug("Could not fetch the voice history: %s", err)
-            return
+            return False
+        fired = False
         for record in sorted(records, key=lambda r: r.timestamp):
             previous = data.last_called
             if previous is None or record.timestamp > previous.timestamp:
@@ -708,12 +724,49 @@ class AmazonEchoCoordinator(DataUpdateCoordinator[AmazonEchoData]):
             if seed or record.timestamp <= self._last_voice:
                 continue
             self._last_voice = record.timestamp
+            fired = True
             async_dispatcher_send(
                 self.hass, f"{SIGNAL_VOICE}_{self.config_entry.entry_id}", record
             )
             self.hass.bus.async_fire(BUS_VOICE_COMMAND, self._voice_event(record))
             if previous is None or previous.device_serial != record.device_serial:
                 self.hass.bus.async_fire(BUS_LAST_CALLED, self._voice_event(record))
+        return fired
+
+    @callback
+    def _async_schedule_voice_fetch(self) -> None:
+        """Read the voice history right after a push, retrying while it is empty.
+
+        The push only says that a device heard something; the words come from a
+        separate request, and Amazon may not have written the record yet. A
+        push that arrives while a read is running asks for one more round.
+        """
+        if self._voice_task is not None and not self._voice_task.done():
+            self._voice_rerun = True
+            return
+        self._voice_task = self.config_entry.async_create_background_task(
+            self.hass, self._async_voice_after_push(), f"{DOMAIN}_voice_push"
+        )
+
+    async def _async_voice_after_push(self) -> None:
+        """Ask for the new record at growing intervals until it shows up."""
+        delays = (VOICE_PUSH_DELAY_SECONDS, *VOICE_RETRY_DELAYS)
+        while True:
+            self._voice_rerun = False
+            for delay in delays:
+                await asyncio.sleep(delay)
+                try:
+                    fired = await self._async_fetch_voice()
+                except AmazonEchoAuthenticationError:
+                    self.async_reauth()
+                    return
+                if fired:
+                    # refresh what hangs on the snapshot (last called device)
+                    self._async_pushed()
+                    break
+            if not self._voice_rerun:
+                return
+            delays = (VOICE_PUSH_DELAY_SECONDS, *VOICE_RERUN_DELAYS)
 
     @callback
     def async_schedule_voice_refresh(self) -> None:
diff --git a/tests/conftest.py b/tests/conftest.py
index 06f6ea4..a6e3fa4 100644
--- a/tests/conftest.py
+++ b/tests/conftest.py
@@ -244,6 +244,11 @@ def no_delays() -> Generator[None]:
     with (
         patch("custom_components.amazon_echo.coordinator.WRITE_SETTLE_SECONDS", 0),
         patch("custom_components.amazon_echo.coordinator.PUSH_DEBOUNCE_SECONDS", 0),
+        patch("custom_components.amazon_echo.coordinator.VOICE_PUSH_DELAY_SECONDS", 0),
+        patch(
+            "custom_components.amazon_echo.coordinator.VOICE_RETRY_DELAYS", (0, 0, 0)
+        ),
+        patch("custom_components.amazon_echo.coordinator.VOICE_RERUN_DELAYS", (0,)),
     ):
         yield
 
diff --git a/tests/test_coordinator.py b/tests/test_coordinator.py
index d7c446c..270fe18 100644
--- a/tests/test_coordinator.py
+++ b/tests/test_coordinator.py
@@ -400,6 +400,109 @@ async def test_voice_event_from_push(
     assert hass.states.get(entity_id).state == fired_at
 
 
+def _record(
+    now, rec_id: str = "rec-late", utterance: str = "play matrix"
+) -> VoiceRecord:
+    return VoiceRecord(
+        id=rec_id,
+        timestamp=now + timedelta(seconds=5),
+        device_serial=ECHO,
+        utterance=utterance,
+        response="",
+        intent="PlayIntent",
+        person=None,
+    )
+
+
+async def test_voice_retries_until_the_record_is_written(
+    hass: HomeAssistant,
+    mock_client: MagicMock,
+    mock_push: FakePush,
+    mock_local: dict[str, AsyncMock],
+    mock_config_entry: MockConfigEntry,
+) -> None:
+    """The push can beat Amazon's own write: ask again instead of losing it."""
+    await setup_integration(hass, mock_config_entry)
+    entity_id = "event.kitchen_echo_voice_command"
+    record = _record(dt_util.utcnow())
+    # empty, empty, then the record shows up
+    mock_client.get_voice_history.reset_mock()
+    mock_client.get_voice_history.side_effect = [[], [], [record], [record]]
+    mock_push.emit("PUSH_ACTIVITY", ECHO)
+    await _settle(hass)
+    state = hass.states.get(entity_id)
+    assert state.attributes["utterance"] == "play matrix"
+    # it stopped asking once it had the record
+    assert mock_client.get_voice_history.await_count == 3
+
+
+async def test_voice_retries_are_bounded(
+    hass: HomeAssistant,
+    mock_client: MagicMock,
+    mock_push: FakePush,
+    mock_local: dict[str, AsyncMock],
+    mock_config_entry: MockConfigEntry,
+) -> None:
+    """An activity push with no new words costs a handful of requests, not a loop."""
+    await setup_integration(hass, mock_config_entry)
+    mock_client.get_voice_history.reset_mock()
+    mock_client.get_voice_history.return_value = []
+    mock_push.emit("PUSH_ACTIVITY", ECHO)
+    await _settle(hass)
+    assert mock_client.get_voice_history.await_count == 4  # 1 + 3 retries
+    assert hass.states.get("event.kitchen_echo_voice_command").state == "unknown"
+
+
+async def test_voice_push_while_reading_asks_for_one_more_round(
+    hass: HomeAssistant,
+    mock_client: MagicMock,
+    mock_push: FakePush,
+    mock_local: dict[str, AsyncMock],
+    mock_config_entry: MockConfigEntry,
+) -> None:
+    """Activity and equalizer pushes of one request must not double the requests."""
+    await setup_integration(hass, mock_config_entry)
+    entity_id = "event.kitchen_echo_voice_command"
+    now = dt_util.utcnow()
+    first = _record(now, "rec-1", "first")
+    second = _record(now + timedelta(seconds=10), "rec-2", "second")
+    gate = asyncio.Event()
+
+    async def history(**_kwargs):
+        if not gate.is_set():
+            await gate.wait()
+            return [first]
+        return [second, first]
+
+    mock_client.get_voice_history.reset_mock()
+    mock_client.get_voice_history.side_effect = history
+    mock_push.emit("PUSH_ACTIVITY", ECHO)
+    await asyncio.sleep(0.01)  # the first read is now waiting on the gate
+    mock_push.emit("PUSH_EQUALIZER_STATE_CHANGE", ECHO, bass=0, midrange=0, treble=0)
+    gate.set()
+    await _settle(hass)
+    assert hass.states.get(entity_id).attributes["utterance"] == "second"
+    # one read for the first push, one extra round for the second: no more
+    assert mock_client.get_voice_history.await_count == 2
+
+
+async def test_voice_auth_error_starts_reauth(
+    hass: HomeAssistant,
+    mock_client: MagicMock,
+    mock_push: FakePush,
+    mock_local: dict[str, AsyncMock],
+    mock_config_entry: MockConfigEntry,
+) -> None:
+    await setup_integration(hass, mock_config_entry)
+    mock_client.get_voice_history.side_effect = AmazonEchoAuthenticationError("expired")
+    mock_push.emit("PUSH_ACTIVITY", ECHO)
+    await _settle(hass)
+    assert any(
+        flow["context"]["source"] == "reauth"
+        for flow in hass.config_entries.flow.async_progress()
+    )
+
+
 async def test_push_auth_error_starts_reauth(
     hass: HomeAssistant,
     mock_client: MagicMock,
