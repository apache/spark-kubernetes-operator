/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.spark.k8s.operator.status;

import static org.apache.spark.k8s.operator.status.ApplicationStateSummary.Submitted;
import static org.apache.spark.k8s.operator.status.ApplicationStateSummary.Succeeded;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.TreeMap;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import org.apache.spark.k8s.operator.Constants;
import org.apache.spark.k8s.operator.spec.ResourceRetainPolicy;
import org.apache.spark.k8s.operator.spec.RestartConfig;
import org.apache.spark.k8s.operator.spec.RestartPolicy;

class ApplicationStatusTest {
  private static final Map<String, ExecutorState> EXECUTORS =
      Map.of("app-exec-1", ExecutorState.RUNNING, "app-exec-2", ExecutorState.PENDING);

  @Test
  void testInitStatus() {
    ApplicationStatus applicationStatus = new ApplicationStatus();
    assertEquals(Submitted, applicationStatus.currentState.currentStateSummary);
    assertEquals(1, applicationStatus.getStateTransitionHistory().size());
    assertEquals(
        applicationStatus.currentState, applicationStatus.getStateTransitionHistory().get(0L));
  }

  @Test
  void testAppendNewState() {
    ApplicationStatus applicationStatus = new ApplicationStatus();
    ApplicationState newState = new ApplicationState(ApplicationStateSummary.RunningHealthy, "foo");
    ApplicationStatus newStatus = applicationStatus.appendNewState(newState);
    assertEquals(2, newStatus.getStateTransitionHistory().size());
    assertEquals(newState, newStatus.getStateTransitionHistory().get(1L));
  }

  @Test
  void testTerminateOrRestartWithoutRetry() {
    RestartConfig noRetryConfig = new RestartConfig();
    noRetryConfig.setRestartPolicy(RestartPolicy.Never);
    String messageOverride = "foo";

    // without retry
    ApplicationStatus status =
        new ApplicationStatus().appendNewState(new ApplicationState(Succeeded, "bar"));
    ApplicationStatus updatedStatusReleaseResource =
        status.terminateOrRestart(
            noRetryConfig, messageOverride, false);
    assertEquals(
        ApplicationStateSummary.ResourceReleased,
        updatedStatusReleaseResource.getCurrentState().getCurrentStateSummary());
    assertTrue(
        updatedStatusReleaseResource.getCurrentState().getMessage().contains(messageOverride));
    assertEquals(
        0L, updatedStatusReleaseResource.getCurrentAttemptSummary().getAttemptInfo().getId());
  }

  @Test
  void testTerminateOrRestartWithRetry() {
    RestartConfig alwaysRetryConfig = new RestartConfig();
    alwaysRetryConfig.setRestartPolicy(RestartPolicy.Always);
    alwaysRetryConfig.setMaxRestartAttempts(1L);
    String messageOverride = "foo";

    ApplicationStatus status =
        new ApplicationStatus().appendNewState(new ApplicationState(Succeeded, "bar"));

    // retry policy set
    ApplicationStatus restartReleaseResource =
        status.terminateOrRestart(
            alwaysRetryConfig, messageOverride, false);
    assertEquals(
        ApplicationStateSummary.ScheduledToRestart,
        restartReleaseResource.getCurrentState().getCurrentStateSummary());
    assertTrue(restartReleaseResource.getCurrentState().getMessage().contains(messageOverride));
    assertEquals(1L, restartReleaseResource.getCurrentAttemptSummary().getAttemptInfo().getId());

    // trim state history for new restart
    ApplicationStatus restartTrimHistory =
        status.terminateOrRestart(
            alwaysRetryConfig, messageOverride, true);
    assertEquals(
        ApplicationStateSummary.ScheduledToRestart,
        restartTrimHistory.getCurrentState().getCurrentStateSummary());
    assertTrue(restartTrimHistory.getCurrentState().getMessage().contains(messageOverride));
    assertEquals(1L, restartTrimHistory.getCurrentAttemptSummary().getAttemptInfo().getId());
    assertEquals(1L, restartTrimHistory.getStateTransitionHistory().size());
    assertNotNull(restartTrimHistory.getPreviousAttemptSummary().getStateTransitionHistory());
    assertEquals(
        status.getStateTransitionHistory(),
        restartTrimHistory.getPreviousAttemptSummary().getStateTransitionHistory());

    // retry policy set but max retry attempt reached
    alwaysRetryConfig.setMaxRestartAttempts(1L);
    ApplicationStatus restartFailed =
        restartReleaseResource.appendNewState(
            new ApplicationState(ApplicationStateSummary.Failed, "bar"));
    ApplicationStatus maxRestartExceededReleaseResource =
        restartFailed.terminateOrRestart(
            alwaysRetryConfig, messageOverride, false);
    assertEquals(
        ApplicationStateSummary.ResourceReleased,
        maxRestartExceededReleaseResource.getCurrentState().getCurrentStateSummary());
    assertEquals(
        String.format(Constants.EXCEED_MAX_RETRY_ATTEMPT_MESSAGE, 1L) + " " + messageOverride,
        maxRestartExceededReleaseResource.getCurrentState().getMessage());
    assertEquals(
        1L, maxRestartExceededReleaseResource.getCurrentAttemptSummary().getAttemptInfo().getId());
  }

  @Test
  @SuppressWarnings("removal")
  void testDeprecatedTerminateOrRestartIgnoresResourceRetainPolicy() {
    RestartConfig noRetryConfig = new RestartConfig();
    noRetryConfig.setRestartPolicy(RestartPolicy.Never);
    ApplicationStatus status =
        new ApplicationStatus()
            .appendNewState(new ApplicationState(ApplicationStateSummary.Failed, "bar"));
    for (ResourceRetainPolicy policy : ResourceRetainPolicy.values()) {
      ApplicationState state =
          status.terminateOrRestart(noRetryConfig, policy, "foo", false).getCurrentState();
      assertEquals(ApplicationStateSummary.ResourceReleased, state.getCurrentStateSummary());
      assertEquals("foo", state.getMessage());
    }

    RestartConfig noMoreRestart = new RestartConfig();
    noMoreRestart.setRestartPolicy(RestartPolicy.Always);
    noMoreRestart.setMaxRestartAttempts(0L);
    String exceeded = String.format(Constants.EXCEED_MAX_RETRY_ATTEMPT_MESSAGE, 0L) + " foo";
    for (ResourceRetainPolicy policy : ResourceRetainPolicy.values()) {
      ApplicationState state =
          status.terminateOrRestart(noMoreRestart, policy, "foo", false).getCurrentState();
      assertEquals(ApplicationStateSummary.ResourceReleased, state.getCurrentStateSummary());
      assertEquals(exceeded, state.getMessage());
    }
  }

  @Test
  void testTerminateOrRestartWithRestartCounterReset() throws Exception {
    RestartConfig restartConfigWithCounter = new RestartConfig();
    restartConfigWithCounter.setRestartPolicy(RestartPolicy.Always);
    restartConfigWithCounter.setMaxRestartAttempts(1L);
    restartConfigWithCounter.setRestartCounterResetMillis(300000L); // 5 minutes
    String messageOverride = "restart counter test";

    // Create a status with states spanning more than 5 minutes
    Instant now = Instant.now();
    Instant tenMinutesAgo = now.minus(Duration.ofMinutes(10));

    ApplicationStatus status = createInitialStatusWithSubmittedTime(tenMinutesAgo);

    status =
        status
            .appendNewState(new ApplicationState(ApplicationStateSummary.DriverRequested, ""))
            .appendNewState(new ApplicationState(ApplicationStateSummary.DriverReady, ""))
            .appendNewState(new ApplicationState(ApplicationStateSummary.RunningHealthy, ""))
            .appendNewState(new ApplicationState(Succeeded, ""));

    // Test restart with counter reset (duration > restartCounterResetMillis)
    ApplicationStatus restartWithReset =
        status.terminateOrRestart(
            restartConfigWithCounter, messageOverride, false);

    assertEquals(
        ApplicationStateSummary.ScheduledToRestart,
        restartWithReset.getCurrentState().getCurrentStateSummary());
    assertTrue(restartWithReset.getCurrentState().getMessage().contains(messageOverride));
    // Counter should be reset in current attempt therefore it's 1 in the new attempt, next attempt
    // ID is also 1
    assertEquals(1L, restartWithReset.getCurrentAttemptSummary().getAttemptInfo().getId());
    assertEquals(
        1L, restartWithReset.getCurrentAttemptSummary().getAttemptInfo().getRestartCounter());

    // Test reset restart counter with previous attempt in history
    Instant tenMinutesLater = now.plus(Duration.ofMinutes(10));
    ApplicationState secondAttemptStoppingState = new ApplicationState(Succeeded, "");
    secondAttemptStoppingState.setLastTransitionTime(tenMinutesLater.toString());
    status =
        restartWithReset
            .appendNewState(new ApplicationState(ApplicationStateSummary.DriverRequested, ""))
            .appendNewState(new ApplicationState(ApplicationStateSummary.DriverReady, ""))
            .appendNewState(new ApplicationState(ApplicationStateSummary.RunningHealthy, ""))
            .appendNewState(secondAttemptStoppingState);

    ApplicationStatus secondAttemptRestart =
        status.terminateOrRestart(
            restartConfigWithCounter, messageOverride, false);
    assertEquals(
        ApplicationStateSummary.ScheduledToRestart,
        secondAttemptRestart.getCurrentState().getCurrentStateSummary());
    // Counter should be reset in current attempt therefore it's again 1 in the new attempt, next
    // attempt ID is incremented to 2
    assertEquals(2L, secondAttemptRestart.getCurrentAttemptSummary().getAttemptInfo().getId());
    assertEquals(
        1L, secondAttemptRestart.getCurrentAttemptSummary().getAttemptInfo().getRestartCounter());

    // validate status with history trimmed
    ApplicationStatus secondAttemptRestartTrimmed =
        status.terminateOrRestart(
            restartConfigWithCounter, messageOverride, true);
    assertEquals(
        ApplicationStateSummary.ScheduledToRestart,
        secondAttemptRestartTrimmed.getCurrentState().getCurrentStateSummary());
    assertTrue(
        secondAttemptRestartTrimmed.getCurrentState().getMessage().contains(messageOverride));
    assertEquals(
        2L, secondAttemptRestartTrimmed.getCurrentAttemptSummary().getAttemptInfo().getId());
    assertEquals(
        1L,
        secondAttemptRestartTrimmed
            .getCurrentAttemptSummary()
            .getAttemptInfo()
            .getRestartCounter());

    // Test restart without counter reset (duration < restartCounterResetMillis)
    Instant twoMinutesLater = now.plus(Duration.ofMinutes(2));
    ApplicationState thirdAttemptEnd = new ApplicationState(Succeeded, "recent");
    thirdAttemptEnd.setLastTransitionTime(twoMinutesLater.toString());

    status =
        secondAttemptRestart
            .appendNewState(new ApplicationState(ApplicationStateSummary.DriverRequested, ""))
            .appendNewState(thirdAttemptEnd);
    ApplicationStatus thirdAttemptTerminate =
        status.terminateOrRestart(
            restartConfigWithCounter, messageOverride, false);
    assertEquals(
        ApplicationStateSummary.ResourceReleased,
        thirdAttemptTerminate.getCurrentState().getCurrentStateSummary());
    // Counter should not be reset in current attempt
    assertEquals(2L, thirdAttemptTerminate.getCurrentAttemptSummary().getAttemptInfo().getId());
    assertEquals(
        1L, thirdAttemptTerminate.getCurrentAttemptSummary().getAttemptInfo().getRestartCounter());

    // Test restart without counter reset in a trimmed status
    status =
        secondAttemptRestartTrimmed
            .appendNewState(new ApplicationState(ApplicationStateSummary.DriverRequested, ""))
            .appendNewState(thirdAttemptEnd);
    ApplicationStatus thirdAttemptTerminateTrimmed =
        status.terminateOrRestart(
            restartConfigWithCounter, messageOverride, true);
    assertEquals(
        ApplicationStateSummary.ResourceReleased,
        thirdAttemptTerminateTrimmed.getCurrentState().getCurrentStateSummary());
    assertTrue(restartWithReset.getCurrentState().getMessage().contains(messageOverride));
    // Counter should not be reset in current attempt
    assertEquals(
        2L, thirdAttemptTerminateTrimmed.getCurrentAttemptSummary().getAttemptInfo().getId());
    assertEquals(
        1L,
        thirdAttemptTerminateTrimmed
            .getCurrentAttemptSummary()
            .getAttemptInfo()
            .getRestartCounter());
  }

  @Test
  void testFindFirstStateOfCurrentAttempt() throws Exception {
    // Test with single state (Submitted)
    ApplicationStatus status = new ApplicationStatus();
    ApplicationState firstState = status.findFirstStateOfCurrentAttempt();
    assertEquals(Submitted, firstState.getCurrentStateSummary());

    // Test with multiple states including initializing state
    ApplicationStatus statusWithRestart =
        new ApplicationStatus()
            .appendNewState(new ApplicationState(ApplicationStateSummary.DriverRequested, ""))
            .appendNewState(new ApplicationState(ApplicationStateSummary.RunningHealthy, ""))
            .appendNewState(new ApplicationState(ApplicationStateSummary.Failed, ""))
            .appendNewState(new ApplicationState(ApplicationStateSummary.ScheduledToRestart, ""));

    ApplicationState firstStateAfterRestart = statusWithRestart.findFirstStateOfCurrentAttempt();
    assertEquals(
        ApplicationStateSummary.ScheduledToRestart,
        firstStateAfterRestart.getCurrentStateSummary());

    // Test with states but no initializing state (should return first entry)
    Map<Long, ApplicationState> history = new TreeMap<>();
    history.put(0L, new ApplicationState(ApplicationStateSummary.DriverRequested, ""));
    history.put(1L, new ApplicationState(ApplicationStateSummary.RunningHealthy, ""));
    history.put(2L, new ApplicationState(Succeeded, ""));
    ApplicationStatus statusNoInitializing =
        new ApplicationStatus(
            new ApplicationState(Succeeded, ""),
            history,
            new ApplicationAttemptSummary(),
            new ApplicationAttemptSummary());

    ApplicationState firstStateNoInit = statusNoInitializing.findFirstStateOfCurrentAttempt();
    assertEquals(
        ApplicationStateSummary.DriverRequested, firstStateNoInit.getCurrentStateSummary());
  }

  @Test
  void testCalculateCurrentAttemptDuration() throws Exception {
    // Test with barely empty status
    ApplicationStatus status = new ApplicationStatus();
    Duration duration = status.calculateCurrentAttemptDuration();
    assertNotNull(duration);
    assertTrue(duration.toMillis() >= 0);

    // Test with multiple states
    ApplicationStatus statusWithStates =
        new ApplicationStatus()
            .appendNewState(new ApplicationState(Submitted, ""))
            .appendNewState(new ApplicationState(ApplicationStateSummary.DriverRequested, ""))
            .appendNewState(new ApplicationState(ApplicationStateSummary.RunningHealthy, ""));

    Duration durationMultipleStates = statusWithStates.calculateCurrentAttemptDuration();
    assertNotNull(durationMultipleStates);
    assertTrue(durationMultipleStates.toMillis() >= 0);

    // Test with restart scenario - duration should be calculated from the first state after
    // ScheduledToRestart (DriverRequested), excluding the time spent in backoff or suspended.
    // Create states with explicit timestamps
    Instant now = Instant.now();
    Instant oneHourAgo = now.minus(Duration.ofHours(1));
    Instant tenMinutesAgo = now.minus(Duration.ofMinutes(10));
    Instant fiveMinutesAgo = now.minus(Duration.ofMinutes(5));

    ApplicationState expectedSecondAttemptStart =
        new ApplicationState(ApplicationStateSummary.ScheduledToRestart, "");
    expectedSecondAttemptStart.setLastTransitionTime(tenMinutesAgo.toString());
    ApplicationState secondAttemptDriverRequested =
        new ApplicationState(ApplicationStateSummary.DriverRequested, "");
    secondAttemptDriverRequested.setLastTransitionTime(fiveMinutesAgo.toString());
    ApplicationState expectedSecondAttemptEnd =
        new ApplicationState(ApplicationStateSummary.Failed, "");

    ApplicationStatus statusWithRestarts =
        createInitialStatusWithSubmittedTime(oneHourAgo)
            .appendNewState(new ApplicationState(ApplicationStateSummary.DriverRequested, ""))
            .appendNewState(new ApplicationState(ApplicationStateSummary.RunningHealthy, ""))
            .appendNewState(new ApplicationState(ApplicationStateSummary.Failed, ""))
            .appendNewState(expectedSecondAttemptStart)
            .appendNewState(secondAttemptDriverRequested)
            .appendNewState(expectedSecondAttemptEnd);

    // Verify it finds ScheduledToRestart as the first state of current attempt
    ApplicationState firstState = statusWithRestarts.findFirstStateOfCurrentAttempt();
    assertEquals(expectedSecondAttemptStart, firstState);

    // Verify duration is calculated from DriverRequested state (5 minutes ago)
    Duration durationAfterRestart = statusWithRestarts.calculateCurrentAttemptDuration();
    assertNotNull(durationAfterRestart);

    Duration expectedDuration =
        Duration.between(
            fiveMinutesAgo, Instant.parse(expectedSecondAttemptEnd.getLastTransitionTime()));
    assertEquals(expectedDuration, durationAfterRestart);
  }

  @Test
  void testTimeHeldInScheduledToRestartDoesNotResetRestartCounter() {
    RestartConfig config = new RestartConfig();
    config.setRestartPolicy(RestartPolicy.Always);
    config.setMaxRestartAttempts(1L);
    config.setRestartCounterResetMillis(3600000L); // 1 hour

    Instant now = Instant.now();
    Instant threeHoursAgo = now.minus(Duration.ofHours(3));
    // The first attempt fails right away
    ApplicationStatus status =
        createInitialStatusWithSubmittedTime(threeHoursAgo)
            .appendNewState(stateAt(ApplicationStateSummary.DriverRequested, threeHoursAgo))
            .appendNewState(stateAt(ApplicationStateSummary.Failed, threeHoursAgo));

    for (boolean trimStateTransitionHistory : new boolean[] {false, true}) {
      ApplicationStatus restarted =
          status.terminateOrRestart(
              config, null, trimStateTransitionHistory);
      assertEquals(
          ApplicationStateSummary.ScheduledToRestart,
          restarted.getCurrentState().getCurrentStateSummary());
      assertEquals(1L, restarted.getCurrentAttemptSummary().getAttemptInfo().getRestartCounter());

      // The permitted retry is held (e.g. suspended) for two hours before it resumes and fails
      // immediately: the time spent on hold must not count as a successful run.
      restarted.getCurrentState().setLastTransitionTime(now.minus(Duration.ofHours(2)).toString());
      ApplicationStatus resumed =
          restarted
              .appendNewState(stateAt(ApplicationStateSummary.DriverRequested, now))
              .appendNewState(stateAt(ApplicationStateSummary.Failed, now));

      ApplicationStatus terminated =
          resumed.terminateOrRestart(
              config, null, trimStateTransitionHistory);
      assertEquals(
          ApplicationStateSummary.ResourceReleased,
          terminated.getCurrentState().getCurrentStateSummary());
    }
  }

  @Test
  void testResumeStartsNextAttemptWithoutCountingARestart() {
    // The second attempt, after a restart on a scheduling failure, runs until it is suspended
    ApplicationAttemptInfo attemptInfo = new ApplicationAttemptInfo(1L, 1L, 1L, 1L);
    ApplicationStatus suspended =
        new ApplicationStatus(
                new ApplicationState(ApplicationStateSummary.ScheduledToRestart, ""),
                Map.of(4L, new ApplicationState(ApplicationStateSummary.ScheduledToRestart, "")),
                new ApplicationAttemptSummary(),
                new ApplicationAttemptSummary(attemptInfo))
            .appendNewState(new ApplicationState(ApplicationStateSummary.DriverRequested, ""))
            .appendNewState(new ApplicationState(ApplicationStateSummary.RunningHealthy, ""))
            .appendNewState(new ApplicationState(ApplicationStateSummary.Suspended, ""));

    for (boolean trimStateTransitionHistory : new boolean[] {false, true}) {
      ApplicationStatus resumed = suspended.resume("resumed", trimStateTransitionHistory);

      ApplicationState state = resumed.getCurrentState();
      assertEquals(Submitted, state.getCurrentStateSummary());
      assertEquals("resumed", state.getMessage());
      assertEquals(state, resumed.getStateTransitionHistory().get(8L));
      // The restart counters stay, since the suspended attempt neither failed nor finished, while
      // its driver was requested, which ends a run of consecutive scheduling failures
      assertEquals(
          new ApplicationAttemptInfo(2L, 1L, 1L, 0L),
          resumed.getCurrentAttemptSummary().getAttemptInfo());
      if (trimStateTransitionHistory) {
        // Like a restart, the history of the suspended attempt moves to the previous attempt
        assertEquals(1, resumed.getStateTransitionHistory().size());
        assertEquals(attemptInfo, resumed.getPreviousAttemptSummary().getAttemptInfo());
        assertEquals(
            suspended.getStateTransitionHistory(),
            resumed.getPreviousAttemptSummary().getStateTransitionHistory());
      } else {
        assertEquals(5, resumed.getStateTransitionHistory().size());
        assertEquals(suspended.getCurrentAttemptSummary(), resumed.getPreviousAttemptSummary());
      }
    }
  }

  @Test
  void testOnlySuspendedApplicationIsResumed() {
    for (ApplicationStateSummary summary : ApplicationStateSummary.values()) {
      if (summary != ApplicationStateSummary.Suspended) {
        ApplicationStatus status =
            new ApplicationStatus().appendNewState(new ApplicationState(summary, ""));
        assertThrows(
            IllegalStateException.class,
            () -> assertNotNull(status.resume("", true)),
            summary.name());
      }
    }
  }

  @Test
  void testResumeEndsConsecutiveSchedulingFailures() {
    RestartConfig config =
        RestartConfig.builder()
            .restartPolicy(RestartPolicy.Always)
            .maxRestartAttempts(10L)
            .maxRestartOnSchedulingFailure(1L)
            .build();
    // The first attempt fails to be scheduled, and the second one gets its driver and runs until
    // it is suspended
    ApplicationStatus suspended =
        new ApplicationStatus()
            .appendNewState(new ApplicationState(ApplicationStateSummary.SchedulingFailure, ""))
            .terminateOrRestart(config, null, true)
            .appendNewState(new ApplicationState(ApplicationStateSummary.DriverRequested, ""))
            .appendNewState(new ApplicationState(ApplicationStateSummary.RunningHealthy, ""))
            .appendNewState(new ApplicationState(ApplicationStateSummary.Suspended, ""));

    // A scheduling failure of the resumed attempt does not follow the first one, so it restarts
    ApplicationStatus restarted =
        suspended
            .resume("", true)
            .appendNewState(new ApplicationState(ApplicationStateSummary.SchedulingFailure, ""))
            .terminateOrRestart(config, null, true);
    assertEquals(
        ApplicationStateSummary.ScheduledToRestart,
        restarted.getCurrentState().getCurrentStateSummary());
  }

  @Test
  void testRunBeforeSuspensionDoesNotResetRestartCounter() {
    RestartConfig config = new RestartConfig();
    config.setRestartPolicy(RestartPolicy.Always);
    config.setMaxRestartAttempts(1L);
    config.setRestartCounterResetMillis(3600000L); // 1 hour

    Instant now = Instant.now();
    Instant fourHoursAgo = now.minus(Duration.ofHours(4));
    // After its only permitted restart, the attempt runs for two hours until it is suspended, and
    // stays suspended for two hours
    ApplicationStatus suspended =
        new ApplicationStatus(
                stateAt(ApplicationStateSummary.ScheduledToRestart, fourHoursAgo),
                Map.of(4L, stateAt(ApplicationStateSummary.ScheduledToRestart, fourHoursAgo)),
                new ApplicationAttemptSummary(),
                new ApplicationAttemptSummary(new ApplicationAttemptInfo(1L, 1L, 0L, 0L)))
            .appendNewState(stateAt(ApplicationStateSummary.DriverRequested, fourHoursAgo))
            .appendNewState(
                stateAt(ApplicationStateSummary.Suspended, now.minus(Duration.ofHours(2))));

    for (boolean trimStateTransitionHistory : new boolean[] {false, true}) {
      // The resumed attempt fails right away. Neither the run before the suspension nor the
      // suspension counts as a run of the resumed attempt, so no more restart is permitted.
      ApplicationStatus failed =
          suspended
              .resume("", trimStateTransitionHistory)
              .appendNewState(stateAt(ApplicationStateSummary.DriverRequested, now))
              .appendNewState(stateAt(ApplicationStateSummary.Failed, now));
      ApplicationStatus terminated =
          failed.terminateOrRestart(config, null, trimStateTransitionHistory);
      assertEquals(
          ApplicationStateSummary.ResourceReleased,
          terminated.getCurrentState().getCurrentStateSummary());
    }
  }

  private ApplicationState stateAt(ApplicationStateSummary summary, Instant time) {
    ApplicationState state = new ApplicationState(summary, "");
    state.setLastTransitionTime(time.toString());
    return state;
  }

  private ApplicationStatus createInitialStatusWithSubmittedTime(Instant submittedTime) {
    ApplicationStatus status = new ApplicationStatus();
    ApplicationState submittedState = status.getStateTransitionHistory().get(0L);
    submittedState.setLastTransitionTime(submittedTime.toString());
    return status;
  }

  @Test
  void terminateOrRestartUsesFailureOverrideForFailedState() {
    RestartConfig config =
        RestartConfig.builder()
            .restartPolicy(RestartPolicy.Always)
            .maxRestartAttempts(10L)
            .maxRestartOnFailure(0L)
            .build();

    ApplicationStatus status =
        new ApplicationStatus()
            .appendNewState(new ApplicationState(ApplicationStateSummary.DriverRequested, ""))
            .appendNewState(new ApplicationState(ApplicationStateSummary.RunningHealthy, ""))
            .appendNewState(new ApplicationState(ApplicationStateSummary.Failed, "error"));

    ApplicationStatus restarted =
        status.terminateOrRestart(config, null, false);

    assertEquals(
        ApplicationStateSummary.ResourceReleased,
        restarted.getCurrentState().getCurrentStateSummary());
    assertEquals(0L, restarted.getCurrentAttemptSummary().getAttemptInfo().getId());
  }

  @Test
  void terminateOrRestartUsesGeneralMaxAttemptsForNonFailureState() {
    RestartConfig config =
        RestartConfig.builder()
            .restartPolicy(RestartPolicy.Always)
            .maxRestartAttempts(10L)
            .maxRestartOnFailure(0L)
            .build();

    ApplicationStatus status =
        new ApplicationStatus()
            .appendNewState(new ApplicationState(ApplicationStateSummary.DriverRequested, ""))
            .appendNewState(new ApplicationState(ApplicationStateSummary.RunningHealthy, ""))
            .appendNewState(new ApplicationState(Succeeded, "completed"));

    ApplicationStatus restarted =
        status.terminateOrRestart(config, null, false);

    assertEquals(
        ApplicationStateSummary.ScheduledToRestart,
        restarted.getCurrentState().getCurrentStateSummary());
    assertEquals(1L, restarted.getCurrentAttemptSummary().getAttemptInfo().getId());
  }

  @Test
  void terminateOrRestartSchedulingFailureUsesSchedulingOverride() {
    RestartConfig config =
        RestartConfig.builder()
            .restartPolicy(RestartPolicy.Always)
            .maxRestartAttempts(10L)
            .maxRestartOnFailure(10L)
            .maxRestartOnSchedulingFailure(0L)
            .build();

    ApplicationStatus status =
        new ApplicationStatus()
            .appendNewState(new ApplicationState(ApplicationStateSummary.DriverRequested, ""))
            .appendNewState(
                new ApplicationState(ApplicationStateSummary.SchedulingFailure, "quota exceeded"));

    ApplicationStatus restarted =
        status.terminateOrRestart(config, null, false);

    assertEquals(
        ApplicationStateSummary.ResourceReleased,
        restarted.getCurrentState().getCurrentStateSummary());
    assertEquals(0L, restarted.getCurrentAttemptSummary().getAttemptInfo().getId());
  }

  @Test
  void terminateOrRestartSchedulingFailureFallsBackToGeneralFailureOverride() {
    RestartConfig config =
        RestartConfig.builder()
            .restartPolicy(RestartPolicy.Always)
            .maxRestartAttempts(10L)
            .maxRestartOnFailure(0L)
            .build();

    ApplicationStatus status =
        new ApplicationStatus()
            .appendNewState(new ApplicationState(ApplicationStateSummary.DriverRequested, ""))
            .appendNewState(
                new ApplicationState(
                    ApplicationStateSummary.SchedulingFailure, "resources unavailable"));

    ApplicationStatus restarted =
        status.terminateOrRestart(config, null, false);

    assertEquals(
        ApplicationStateSummary.ResourceReleased,
        restarted.getCurrentState().getCurrentStateSummary());
    assertEquals(0L, restarted.getCurrentAttemptSummary().getAttemptInfo().getId());
  }

  @Test
  void consecutiveFailureCounterResetsOnSuccess() {
    RestartConfig config =
        RestartConfig.builder()
            .restartPolicy(RestartPolicy.Always)
            .maxRestartAttempts(10L)
            .maxRestartOnFailure(2L) // Only 2 consecutive failures allowed
            .build();

    ApplicationStatus status = new ApplicationStatus();
    // simulate a F -> S -> F -> F -> F scenario
    // Attempt 1: Fails
    status =
        status
            .appendNewState(new ApplicationState(ApplicationStateSummary.DriverRequested, ""))
            .appendNewState(new ApplicationState(ApplicationStateSummary.Failed, "error1"));

    status = status.terminateOrRestart(config, null, false);
    assertEquals(
        ApplicationStateSummary.ScheduledToRestart,
        status.getCurrentState().getCurrentStateSummary());
    assertEquals(1L, status.getCurrentAttemptSummary().getAttemptInfo().getRestartCounter());
    assertEquals(
        1L, status.getCurrentAttemptSummary().getAttemptInfo().getFailureRestartCounter());

    // Attempt 2: Succeeds - should reset failure counter
    status =
        status
            .appendNewState(new ApplicationState(ApplicationStateSummary.DriverRequested, ""))
            .appendNewState(new ApplicationState(Succeeded, "success1"));

    status = status.terminateOrRestart(config, null, false);
    assertEquals(
        ApplicationStateSummary.ScheduledToRestart,
        status.getCurrentState().getCurrentStateSummary());
    assertEquals(2L, status.getCurrentAttemptSummary().getAttemptInfo().getRestartCounter());
    // Failure counter should be reset to 0
    assertEquals(
        0L, status.getCurrentAttemptSummary().getAttemptInfo().getFailureRestartCounter());

    // Attempt 3: Fails again - failure counter restarts from 1
    status =
        status
            .appendNewState(new ApplicationState(ApplicationStateSummary.DriverRequested, ""))
            .appendNewState(new ApplicationState(ApplicationStateSummary.Failed, "error2"));

    status = status.terminateOrRestart(config, null, false);
    assertEquals(
        ApplicationStateSummary.ScheduledToRestart,
        status.getCurrentState().getCurrentStateSummary());
    assertEquals(3L, status.getCurrentAttemptSummary().getAttemptInfo().getRestartCounter());
    // Failure counter should be 1 (not 2, because success reset it)
    assertEquals(
        1L, status.getCurrentAttemptSummary().getAttemptInfo().getFailureRestartCounter());

    // Attempt 4: Fails again - 2 consecutive failures now
    status =
        status
            .appendNewState(new ApplicationState(ApplicationStateSummary.DriverRequested, ""))
            .appendNewState(new ApplicationState(ApplicationStateSummary.Failed, "error3"));

    status = status.terminateOrRestart(config, null, false);
    assertEquals(
        ApplicationStateSummary.ScheduledToRestart,
        status.getCurrentState().getCurrentStateSummary());
    assertEquals(4L, status.getCurrentAttemptSummary().getAttemptInfo().getRestartCounter());
    assertEquals(
        2L, status.getCurrentAttemptSummary().getAttemptInfo().getFailureRestartCounter());

    // Attempt 5: Fails for third consecutive time - should exceed limit
    status =
        status
            .appendNewState(new ApplicationState(ApplicationStateSummary.DriverRequested, ""))
            .appendNewState(new ApplicationState(ApplicationStateSummary.Failed, "error4"));

    status = status.terminateOrRestart(config, null, false);
    // Should stop because consecutive failure counter 3 > maxRestartOnFailure 2
    assertEquals(
        ApplicationStateSummary.ResourceReleased,
        status.getCurrentState().getCurrentStateSummary());
  }

  @Test
  void schedulingFailureIncrementsBothConsecutiveCounters() {
    RestartConfig config =
        RestartConfig.builder()
            .restartPolicy(RestartPolicy.Always)
            .maxRestartAttempts(10L)
            .maxRestartOnFailure(2L) // Only 2 consecutive general failures
            .maxRestartOnSchedulingFailure(null) // No specific override
            .build();

    ApplicationStatus status = new ApplicationStatus();

    // Attempt 1: Scheduling failure
    status =
        status
            .appendNewState(new ApplicationState(ApplicationStateSummary.DriverRequested, ""))
            .appendNewState(
                new ApplicationState(ApplicationStateSummary.SchedulingFailure, "quota1"));

    status = status.terminateOrRestart(config, null, false);
    assertEquals(1L, status.getCurrentAttemptSummary().getAttemptInfo().getFailureRestartCounter());
    assertEquals(
        1L,
        status.getCurrentAttemptSummary().getAttemptInfo().getSchedulingFailureRestartCounter());

    // Attempt 2: Another scheduling failure
    status =
        status
            .appendNewState(new ApplicationState(ApplicationStateSummary.DriverRequested, ""))
            .appendNewState(
                new ApplicationState(ApplicationStateSummary.SchedulingFailure, "quota2"));

    status = status.terminateOrRestart(config, null, false);
    assertEquals(2L, status.getCurrentAttemptSummary().getAttemptInfo().getFailureRestartCounter());
    assertEquals(
        2L,
        status.getCurrentAttemptSummary().getAttemptInfo().getSchedulingFailureRestartCounter());

    // Attempt 3: Third consecutive scheduling failure - should exceed general failure limit
    status =
        status
            .appendNewState(new ApplicationState(ApplicationStateSummary.DriverRequested, ""))
            .appendNewState(
                new ApplicationState(ApplicationStateSummary.SchedulingFailure, "quota3"));

    status = status.terminateOrRestart(config, null, false);
    // Should stop because consecutive failure counter 3 > maxRestartOnFailure 2
    assertEquals(
        ApplicationStateSummary.ResourceReleased,
        status.getCurrentState().getCurrentStateSummary());
  }

  @Test
  void generalLimitEnforcedEvenForFailures() {
    RestartConfig config =
        RestartConfig.builder()
            .restartPolicy(RestartPolicy.Always)
            .maxRestartAttempts(2L) // General limit
            .maxRestartOnFailure(10L)
            .build();

    ApplicationStatus status = new ApplicationStatus();

    // Attempt 1: Succeeds
    status =
        status
            .appendNewState(new ApplicationState(ApplicationStateSummary.DriverRequested, ""))
            .appendNewState(new ApplicationState(Succeeded, "success1"));

    status = status.terminateOrRestart(config, null, false);
    assertEquals(
        ApplicationStateSummary.ScheduledToRestart,
        status.getCurrentState().getCurrentStateSummary());
    assertEquals(1L, status.getCurrentAttemptSummary().getAttemptInfo().getRestartCounter());

    // Attempt 2: Succeeds
    status =
        status
            .appendNewState(new ApplicationState(ApplicationStateSummary.DriverRequested, ""))
            .appendNewState(new ApplicationState(Succeeded, "success2"));

    status = status.terminateOrRestart(config, null, false);
    assertEquals(
        ApplicationStateSummary.ScheduledToRestart,
        status.getCurrentState().getCurrentStateSummary());
    assertEquals(2L, status.getCurrentAttemptSummary().getAttemptInfo().getRestartCounter());

    // Attempt 3: Fails - should stop due to general limit even though failure limit is 10
    status =
        status
            .appendNewState(new ApplicationState(ApplicationStateSummary.DriverRequested, ""))
            .appendNewState(new ApplicationState(ApplicationStateSummary.Failed, "error"));

    status = status.terminateOrRestart(config, null, false);
    // Should stop because general counter >= general limit
    assertEquals(
        ApplicationStateSummary.ResourceReleased,
        status.getCurrentState().getCurrentStateSummary());
    assertTrue(
        status
            .getCurrentState()
            .getMessage()
            .contains("The maximum number of restart attempts (2) has been exceeded."));
  }

  @Test
  void mixedFailureTypesResetIndependently() {
    RestartConfig config =
        RestartConfig.builder()
            .restartPolicy(RestartPolicy.Always)
            .maxRestartAttempts(10L)
            .maxRestartOnFailure(3L)
            .maxRestartOnSchedulingFailure(2L)
            .build();

    ApplicationStatus status = new ApplicationStatus();

    // Attempt 1: Scheduling failure
    status =
        status
            .appendNewState(new ApplicationState(ApplicationStateSummary.DriverRequested, ""))
            .appendNewState(
                new ApplicationState(ApplicationStateSummary.SchedulingFailure, "quota"));

    status = status.terminateOrRestart(config, null, false);
    assertEquals(1L, status.getCurrentAttemptSummary().getAttemptInfo().getFailureRestartCounter());
    assertEquals(
        1L,
        status.getCurrentAttemptSummary().getAttemptInfo().getSchedulingFailureRestartCounter());

    // Attempt 2: Regular failure (not scheduling)
    status =
        status
            .appendNewState(new ApplicationState(ApplicationStateSummary.DriverRequested, ""))
            .appendNewState(new ApplicationState(ApplicationStateSummary.Failed, "error"));

    status = status.terminateOrRestart(config, null, false);
    assertEquals(2L, status.getCurrentAttemptSummary().getAttemptInfo().getFailureRestartCounter());
    // Scheduling failure counter reset
    assertEquals(
        0L,
        status.getCurrentAttemptSummary().getAttemptInfo().getSchedulingFailureRestartCounter());

    // Attempt 3: Success - resets both counters
    status =
        status
            .appendNewState(new ApplicationState(ApplicationStateSummary.DriverRequested, ""))
            .appendNewState(new ApplicationState(Succeeded, "success"));

    status = status.terminateOrRestart(config, null, false);
    assertEquals(0L, status.getCurrentAttemptSummary().getAttemptInfo().getFailureRestartCounter());
    assertEquals(
        0L,
        status.getCurrentAttemptSummary().getAttemptInfo().getSchedulingFailureRestartCounter());
  }

  @Test
  void testJsonRoundTrip() throws Exception {
    ObjectMapper mapper = new ObjectMapper();
    ApplicationStatus original = new ApplicationStatus();
    original =
        original.appendNewState(
            new ApplicationState(ApplicationStateSummary.DriverRequested, "test"));

    String json = mapper.writeValueAsString(original);
    ApplicationStatus deserialized = mapper.readValue(json, ApplicationStatus.class);

    assertEquals(
        original.getStateTransitionHistory().size(),
        deserialized.getStateTransitionHistory().size());
    assertEquals(
        original.getCurrentState().getCurrentStateSummary(),
        deserialized.getCurrentState().getCurrentStateSummary());
  }

  @Test
  void testDeserializationWithEmptyJson() throws Exception {
    ObjectMapper mapper = new ObjectMapper();
    ApplicationStatus deserialized =
        assertDoesNotThrow(() -> mapper.readValue("{}", ApplicationStatus.class));
    assertNotNull(deserialized.getStateTransitionHistory());
    assertTrue(deserialized.getStateTransitionHistory().isEmpty());
  }

  @Test
  void testDeserializationWithMissingStateTransitionHistory() throws Exception {
    ObjectMapper mapper = new ObjectMapper();
    String json =
        "{\"currentState\":{\"currentStateSummary\":\"Submitted\","
            + "\"lastTransitionTime\":\"2025-01-01T00:00:00Z\",\"message\":\"test\"}}";
    ApplicationStatus deserialized =
        assertDoesNotThrow(() -> mapper.readValue(json, ApplicationStatus.class));
    assertNotNull(deserialized.getStateTransitionHistory());
    assertTrue(deserialized.getStateTransitionHistory().isEmpty());
    assertEquals(Submitted, deserialized.getCurrentState().getCurrentStateSummary());
  }

  @Test
  void testSuspendReasonJsonRoundTrip() throws Exception {
    ObjectMapper mapper = new ObjectMapper();
    ApplicationState suspended =
        new ApplicationState(
            ApplicationStateSummary.Suspended, "test", SuspendReason.KueueEviction);

    String json = mapper.writeValueAsString(suspended);
    assertTrue(json.contains("\"suspendReason\":\"KueueEviction\""));
    assertEquals(suspended, mapper.readValue(json, ApplicationState.class));

    // The reason is set only on a Suspended state, and a status without one still reads
    ApplicationState submitted = new ApplicationState();
    assertNull(submitted.getSuspendReason());
    assertFalse(mapper.writeValueAsString(submitted).contains("suspendReason"));
    assertNull(
        mapper
            .readValue(
                "{\"currentStateSummary\":\"Suspended\",\"message\":\"test\"}",
                ApplicationState.class)
            .getSuspendReason());
  }

  private static ApplicationStatus runningWithExecutors() {
    return new ApplicationStatus()
        .appendNewState(new ApplicationState(ApplicationStateSummary.RunningHealthy, ""))
        .withExecutorState(EXECUTORS);
  }

  @Test
  void testExecutorStateIsEmptyByDefault() {
    assertTrue(new ApplicationStatus().getExecutorState().isEmpty());
  }

  @Test
  void testWithExecutorStateKeepsTheRestOfTheStatus() {
    ApplicationStatus status =
        new ApplicationStatus()
            .appendNewState(new ApplicationState(ApplicationStateSummary.RunningHealthy, ""));
    ApplicationStatus withExecutors = status.withExecutorState(EXECUTORS);
    assertEquals(EXECUTORS, withExecutors.getExecutorState());
    assertEquals(status.getCurrentState(), withExecutors.getCurrentState());
    assertEquals(status.getStateTransitionHistory(), withExecutors.getStateTransitionHistory());
    assertEquals(status.getCurrentAttemptSummary(), withExecutors.getCurrentAttemptSummary());
    assertEquals(status, withExecutors.withExecutorState(Map.of()));
  }

  @Test
  void testExecutorStateIsKeptUntilTheAttemptEndsAndThenFinal() {
    ApplicationStatus succeeded = runningWithExecutors().appendNewState(
        new ApplicationState(Succeeded, ""));
    assertEquals(EXECUTORS, succeeded.getExecutorState());

    RestartConfig noRetryConfig = new RestartConfig();
    noRetryConfig.setRestartPolicy(RestartPolicy.Never);
    ApplicationStatus released = succeeded.terminateOrRestart(noRetryConfig, "", false);
    assertEquals(ApplicationStateSummary.ResourceReleased,
        released.getCurrentState().getCurrentStateSummary());
    assertEquals(
        Map.of("app-exec-1", ExecutorState.COMPLETED, "app-exec-2", ExecutorState.COMPLETED),
        released.getExecutorState());
  }

  @Test
  void testExecutorStateStartsEmptyWithTheNextAttempt() {
    RestartConfig alwaysRetryConfig = new RestartConfig();
    alwaysRetryConfig.setRestartPolicy(RestartPolicy.Always);
    alwaysRetryConfig.setMaxRestartAttempts(1L);
    ApplicationStatus failed = runningWithExecutors().appendNewState(
        new ApplicationState(ApplicationStateSummary.Failed, ""));
    for (boolean trimStateTransitionHistory : new boolean[] {false, true}) {
      ApplicationStatus restarted =
          failed.terminateOrRestart(alwaysRetryConfig, "", trimStateTransitionHistory);
      assertEquals(ApplicationStateSummary.ScheduledToRestart,
          restarted.getCurrentState().getCurrentStateSummary());
      assertTrue(restarted.getExecutorState().isEmpty());
    }
  }

  @Test
  void testExecutorStateIsKeptWhenSuspendedAndStartsEmptyOnResume() {
    ApplicationStatus suspended = runningWithExecutors().appendNewState(
        new ApplicationState(ApplicationStateSummary.Suspended, ""));
    assertEquals(EXECUTORS, suspended.getExecutorState());
    assertTrue(suspended.resume("", true).getExecutorState().isEmpty());
    assertTrue(suspended.resume("", false).getExecutorState().isEmpty());
  }

  @Test
  void testExecutorStateJsonRoundTrip() throws Exception {
    ObjectMapper mapper = new ObjectMapper();
    assertFalse(mapper.writeValueAsString(new ApplicationStatus()).contains("executorState"));

    ApplicationStatus status = runningWithExecutors();
    String json = mapper.writeValueAsString(status);
    assertTrue(json.contains(
        "\"executorState\":{\"app-exec-1\":\"RUNNING\",\"app-exec-2\":\"PENDING\"}"));
    assertEquals(EXECUTORS, mapper.readValue(json, ApplicationStatus.class).getExecutorState());
  }

  @Test
  void testActiveExecutorsAndMaxExecutorIdAreUnsetByDefault() {
    assertNull(new ApplicationStatus().getActiveExecutors());
    assertNull(new ApplicationStatus().getReadyExecutors());
    assertNull(new ApplicationStatus().getMaxExecutorId());
    assertNull(runningWithExecutors().getActiveExecutors());
  }

  @Test
  void testWithExecutorCountsKeepsTheRestOfTheStatus() {
    ApplicationStatus status = runningWithExecutors();
    ApplicationStatus withCount = status.withExecutorCounts(2, 1, 7L);
    assertEquals(2, withCount.getActiveExecutors());
    assertEquals(1, withCount.getReadyExecutors());
    assertEquals(7L, withCount.getMaxExecutorId());
    assertEquals(EXECUTORS, withCount.getExecutorState());
    assertEquals(status.getCurrentState(), withCount.getCurrentState());
    assertEquals(status.getStateTransitionHistory(), withCount.getStateTransitionHistory());
    assertEquals(status, withCount.withExecutorCounts(null, null, null));
    // Recording the executor states keeps the count and the id
    ApplicationStatus withStates = withCount.withExecutorState(Map.of());
    assertEquals(2, withStates.getActiveExecutors());
    assertEquals(1, withStates.getReadyExecutors());
    assertEquals(7L, withStates.getMaxExecutorId());
  }

  @Test
  void testActiveExecutorsAreKeptUntilTheApplicationTerminates() {
    ApplicationStatus succeeded =
        runningWithExecutors()
            .withExecutorCounts(2, 1, 7L)
            .appendNewState(new ApplicationState(Succeeded, ""));
    assertEquals(2, succeeded.getActiveExecutors());
    assertEquals(1, succeeded.getReadyExecutors());
    assertEquals(7L, succeeded.getMaxExecutorId());
    assertEquals(EXECUTORS, succeeded.getExecutorState());

    // The application has released its executors once it terminates, and its executor states
    // are final: those which had not terminated completed, since the attempt succeeded
    RestartConfig noRetryConfig = new RestartConfig();
    noRetryConfig.setRestartPolicy(RestartPolicy.Never);
    ApplicationStatus released = succeeded.terminateOrRestart(noRetryConfig, "", false);
    assertEquals(0, released.getActiveExecutors());
    assertEquals(0, released.getReadyExecutors());
    assertEquals(7L, released.getMaxExecutorId());
    assertEquals(
        Map.of("app-exec-1", ExecutorState.COMPLETED, "app-exec-2", ExecutorState.COMPLETED),
        released.getExecutorState());
  }

  @Test
  void testExecutorStatesAreFinalOnceAFailedApplicationReleasesItsResources() {
    ApplicationStatus failed =
        runningWithExecutors()
            .withExecutorState(
                Map.of(
                    "app-exec-1", ExecutorState.RUNNING,
                    "app-exec-2", ExecutorState.COMPLETED,
                    "app-exec-3", ExecutorState.UNKNOWN))
            .withExecutorCounts(1, 1, 3L)
            .appendNewState(new ApplicationState(ApplicationStateSummary.Failed, ""));
    ApplicationStatus released =
        failed.appendNewState(new ApplicationState(ApplicationStateSummary.ResourceReleased, ""));
    assertEquals(
        Map.of(
            "app-exec-1", ExecutorState.FAILED,
            "app-exec-2", ExecutorState.COMPLETED,
            "app-exec-3", ExecutorState.FAILED),
        released.getExecutorState());
    assertEquals(0, released.getActiveExecutors());
    assertEquals(0, released.getReadyExecutors());
    assertEquals(3L, released.getMaxExecutorId());
    // An application which retains its resources may keep its driver and executors running, so its
    // executors are kept as they are
    ApplicationStatus retained =
        failed.appendNewState(
            new ApplicationState(ApplicationStateSummary.TerminatedWithoutReleaseResources, ""));
    assertEquals(failed.getExecutorState(), retained.getExecutorState());
    assertEquals(1, retained.getActiveExecutors());
    assertEquals(1, retained.getReadyExecutors());
    // Without recorded executors, none is recorded
    ApplicationStatus withoutExecutors =
        new ApplicationStatus()
            .appendNewState(new ApplicationState(ApplicationStateSummary.Failed, ""))
            .appendNewState(new ApplicationState(ApplicationStateSummary.ResourceReleased, ""));
    assertNull(withoutExecutors.getActiveExecutors());
    assertNull(withoutExecutors.getReadyExecutors());
    assertTrue(withoutExecutors.getExecutorState().isEmpty());
  }

  @Test
  void testOnlyTheCurrentAttemptDecidesTheFinalExecutorStates() {
    // Without trimming, the history keeps the Succeeded of the first attempt
    RestartConfig alwaysRetryConfig = new RestartConfig();
    alwaysRetryConfig.setRestartPolicy(RestartPolicy.Always);
    alwaysRetryConfig.setMaxRestartAttempts(1L);
    ApplicationStatus second =
        new ApplicationStatus()
            .appendNewState(new ApplicationState(Succeeded, ""))
            .terminateOrRestart(alwaysRetryConfig, "", false)
            .appendNewState(new ApplicationState(ApplicationStateSummary.RunningHealthy, ""))
            .withExecutorState(Map.of("app-exec-1", ExecutorState.RUNNING))
            .withExecutorCounts(1, 1, 1L);
    // The second attempt is deleted while it runs, so its executor did not complete
    ApplicationStatus released =
        second.appendNewState(new ApplicationState(ApplicationStateSummary.ResourceReleased, ""));
    assertEquals(Map.of("app-exec-1", ExecutorState.FAILED), released.getExecutorState());
  }

  @Test
  void testActiveExecutorsAreKeptWhenSuspendedAndStartOverWithTheNextAttempt() {
    ApplicationStatus running = runningWithExecutors().withExecutorCounts(2, 1, 7L);
    // The executor pods of a suspended application are still running or being deleted
    ApplicationStatus suspended =
        running.appendNewState(new ApplicationState(ApplicationStateSummary.Suspended, ""));
    assertEquals(2, suspended.getActiveExecutors());
    assertEquals(1, suspended.getReadyExecutors());
    assertEquals(7L, suspended.getMaxExecutorId());
    for (boolean trimStateTransitionHistory : new boolean[] {false, true}) {
      ApplicationStatus resumed = suspended.resume("", trimStateTransitionHistory);
      assertNull(resumed.getActiveExecutors());
      assertNull(resumed.getReadyExecutors());
      assertNull(resumed.getMaxExecutorId());
    }

    RestartConfig alwaysRetryConfig = new RestartConfig();
    alwaysRetryConfig.setRestartPolicy(RestartPolicy.Always);
    alwaysRetryConfig.setMaxRestartAttempts(1L);
    ApplicationStatus failed =
        running.appendNewState(new ApplicationState(ApplicationStateSummary.Failed, ""));
    for (boolean trimStateTransitionHistory : new boolean[] {false, true}) {
      ApplicationStatus restarted =
          failed.terminateOrRestart(alwaysRetryConfig, "", trimStateTransitionHistory);
      assertEquals(
          ApplicationStateSummary.ScheduledToRestart,
          restarted.getCurrentState().getCurrentStateSummary());
      assertNull(restarted.getActiveExecutors());
      assertNull(restarted.getReadyExecutors());
      assertNull(restarted.getMaxExecutorId());
    }
  }

  @Test
  void testActiveExecutorsJsonRoundTrip() throws Exception {
    ObjectMapper mapper = new ObjectMapper();
    String json = mapper.writeValueAsString(runningWithExecutors().withExecutorCounts(2, 1, 7L));
    assertTrue(json.contains("\"activeExecutors\":2"));
    assertTrue(json.contains("\"readyExecutors\":1"));
    assertTrue(json.contains("\"maxExecutorId\":7"));
    ApplicationStatus read = mapper.readValue(json, ApplicationStatus.class);
    assertEquals(2, read.getActiveExecutors());
    assertEquals(1, read.getReadyExecutors());
    assertEquals(7L, read.getMaxExecutorId());

    // Unset values are left out, and a status without them still reads
    String unset = mapper.writeValueAsString(runningWithExecutors());
    assertFalse(unset.contains("activeExecutors"));
    assertFalse(unset.contains("readyExecutors"));
    assertFalse(unset.contains("maxExecutorId"));
    assertNull(mapper.readValue("{}", ApplicationStatus.class).getActiveExecutors());
  }
}
