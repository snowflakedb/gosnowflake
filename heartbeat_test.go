package gosnowflake

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sync/atomic"
	"testing"
	"time"
)

func TestUnitPostHeartbeat(t *testing.T) {
	runSnowflakeConnTest(t, func(sct *SCTest) {
		// send heartbeat call, renew expired session and send the heartbeat again with the renewed token
		mock := &heartbeatServerMock{bodies: []string{heartbeatSessionExpiredBody, heartbeatOKBody}}
		sr := newHeartbeatTestRestful(mock, renewToNewToken)
		heartbeat := newDefaultHeartBeat(sr)
		err := heartbeat.heartbeatMain()
		assertNilF(t, err, "failed to heartbeat and renew session")
		assertEqualE(t, mock.tokens[len(mock.tokens)-1], fmt.Sprintf(headerSnowflakeToken, "new-token"), "heartbeat should be sent again with the renewed token")

		heartbeat.restful.FuncPost = postTestError
		err = heartbeat.heartbeatMain()
		assertNotNilF(t, err, "should have failed to start heartbeat")
		assertEqualE(t, err.Error(), "failed to run post method")

		heartbeat.restful.FuncPost = postTestSuccessButInvalidJSON
		err = heartbeat.heartbeatMain()
		assertNotNilF(t, err, "should have failed to start heartbeat")
		assertHasPrefixE(t, err.Error(), "invalid character")

		heartbeat.restful.FuncPost = postTestAppForbiddenError
		err = heartbeat.heartbeatMain()
		assertNotNilF(t, err, "should have failed to start heartbeat")
		driverErr, ok := err.(*SnowflakeError)
		assertTrueF(t, ok, "connection should be snowflakeConn")
		assertEqualE(t, driverErr.Number, ErrFailedToHeartbeat)
	})
}

const (
	heartbeatOKBody             = `{"code":null,"message":null,"success":true}`
	heartbeatSessionExpiredBody = `{"code":"390112","message":"Session token expired.","success":false}`
	heartbeatTruncatedBody      = `{"code":null,"message":null,"succ`
)

func heartbeatRejectedBody(code string) string {
	return fmt.Sprintf(`{"code":%q,"message":"heartbeat rejected","success":false}`, code)
}

// heartbeatServerMock answers heartbeat requests with bodies in order and records the token of each request.
type heartbeatServerMock struct {
	bodies []string
	tokens []string
}

func (m *heartbeatServerMock) post(_ context.Context, _ *snowflakeRestful, _ *url.URL, headers map[string]string, _ []byte, _ time.Duration, _ currentTimeProvider, _ *Config) (*http.Response, error) {
	idx := len(m.tokens)
	m.tokens = append(m.tokens, headers[headerAuthorizationKey])
	if idx >= len(m.bodies) {
		return nil, fmt.Errorf("unexpected heartbeat request #%d", idx+1)
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Body:       &fakeResponseBody{body: []byte(m.bodies[idx])},
	}, nil
}

func newHeartbeatTestRestful(mock *heartbeatServerMock, renew func(context.Context, *snowflakeRestful, time.Duration) error) *snowflakeRestful {
	accessor := getSimpleTokenAccessor()
	accessor.SetTokens("old-token", "master-token", 1)
	return &snowflakeRestful{
		FuncPost:         mock.post,
		FuncRenewSession: renew,
		TokenAccessor:    accessor,
	}
}

func renewToNewToken(_ context.Context, sr *snowflakeRestful, _ time.Duration) error {
	sr.TokenAccessor.SetTokens("new-token", "master-token", 1)
	return nil
}

func TestUnitHeartbeatUnsuccessfulResponse(t *testing.T) {
	testcases := []struct {
		name           string
		body           string
		expectedNumber int
	}{
		{name: "server code is used as error number", body: heartbeatRejectedBody("390111"), expectedNumber: ErrSessionGone},
		{name: "missing code falls back to heartbeat error", body: `{"code":null,"message":"heartbeat rejected","success":false}`, expectedNumber: ErrFailedToHeartbeat},
	}
	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			sr := newHeartbeatTestRestful(&heartbeatServerMock{bodies: []string{tc.body}}, nil)
			err := sendHeartbeat(context.Background(), sr)
			var driverErr *SnowflakeError
			assertErrorsAsF(t, err, &driverErr)
			assertEqualE(t, driverErr.Number, tc.expectedNumber)
			assertStringContainsE(t, driverErr.Message, "heartbeat rejected", "error should contain server message")
		})
	}
}

func TestUnitHeartbeatRechecksSessionAfterRenewal(t *testing.T) {
	testcases := []struct {
		name           string
		secondBody     string
		expectedNumber int
	}{
		{name: "renewed session is alive", secondBody: heartbeatOKBody},
		{name: "renewed session is rejected", secondBody: heartbeatRejectedBody("390111"), expectedNumber: ErrSessionGone},
		{name: "renewed session expires again", secondBody: `{"code":"390112","message":"Session token expired.","success":true}`, expectedNumber: 390112},
	}
	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			mock := &heartbeatServerMock{bodies: []string{heartbeatSessionExpiredBody, tc.secondBody}}
			renewals := 0
			sr := newHeartbeatTestRestful(mock, func(ctx context.Context, sr *snowflakeRestful, timeout time.Duration) error {
				renewals++
				return renewToNewToken(ctx, sr, timeout)
			})

			err := sendHeartbeat(context.Background(), sr)
			if tc.expectedNumber == 0 {
				assertNilE(t, err, "heartbeat should succeed after renewal")
			} else {
				var driverErr *SnowflakeError
				assertErrorsAsF(t, err, &driverErr)
				assertEqualE(t, driverErr.Number, tc.expectedNumber)
			}
			assertDeepEqualE(t, mock.tokens, []string{
				fmt.Sprintf(headerSnowflakeToken, "old-token"),
				fmt.Sprintf(headerSnowflakeToken, "new-token"),
			}, "heartbeat should be sent again with the renewed token")
			assertEqualE(t, renewals, 1, "session token should be renewed at most once")
		})
	}
}

func TestUnitHeartbeatStopsWhenCanceledDuringRenewal(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	mock := &heartbeatServerMock{bodies: []string{heartbeatSessionExpiredBody, heartbeatOKBody}}
	sr := newHeartbeatTestRestful(mock, func(ctx context.Context, sr *snowflakeRestful, timeout time.Duration) error {
		cancel()
		return renewToNewToken(ctx, sr, timeout)
	})

	err := sendHeartbeat(ctx, sr)
	assertErrIsE(t, err, context.Canceled, "heartbeat should report the caller's cancellation")
	assertEqualE(t, len(mock.tokens), 1, "heartbeat should not be sent again after cancellation")
}

func TestUnitHeartbeatRetriesTruncatedResponse(t *testing.T) {
	testcases := []struct {
		name          string
		bodies        []string
		expectedError error
	}{
		{name: "truncated then valid", bodies: []string{heartbeatTruncatedBody, heartbeatOKBody}},
		{name: "truncated twice", bodies: []string{heartbeatTruncatedBody, heartbeatTruncatedBody}, expectedError: io.ErrUnexpectedEOF},
	}
	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			mock := &heartbeatServerMock{bodies: tc.bodies}
			sr := newHeartbeatTestRestful(mock, nil)

			err := sendHeartbeat(context.Background(), sr)
			if tc.expectedError == nil {
				assertNilE(t, err, "heartbeat should succeed after retrying a truncated response")
			} else {
				assertErrIsE(t, err, tc.expectedError, "heartbeat should retry a truncated response only once")
			}
			assertEqualE(t, len(mock.tokens), 2, "heartbeat should be sent twice")
		})
	}
}

func TestUnitPingUsesHeartbeat(t *testing.T) {
	type ctxKey struct{}
	var calledPath string
	var calledCtx context.Context
	mock := &heartbeatServerMock{bodies: []string{heartbeatOKBody}}
	sr := newHeartbeatTestRestful(mock, nil)
	sr.FuncPost = func(ctx context.Context, sr *snowflakeRestful, fullURL *url.URL, headers map[string]string, body []byte, timeout time.Duration, tp currentTimeProvider, cfg *Config) (*http.Response, error) {
		calledPath = fullURL.Path
		calledCtx = ctx
		return mock.post(ctx, sr, fullURL, headers, body, timeout, tp, cfg)
	}
	sc := &snowflakeConn{rest: sr}
	ctx := context.WithValue(context.Background(), ctxKey{}, "caller")

	err := sc.Ping(ctx)
	assertNilF(t, err, "ping should succeed")
	assertEqualE(t, calledPath, heartBeatPath, "ping should call the heartbeat endpoint")
	assertNotNilF(t, calledCtx, "post should be called")
	assertEqualE(t, calledCtx.Value(ctxKey{}), "caller", "ping should pass the caller's context")
}

func TestUnitPingCanceledContext(t *testing.T) {
	sr := &snowflakeRestful{
		FuncPost: func(ctx context.Context, _ *snowflakeRestful, _ *url.URL, _ map[string]string, _ []byte, _ time.Duration, _ currentTimeProvider, _ *Config) (*http.Response, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		},
		TokenAccessor: getSimpleTokenAccessor(),
	}
	sc := &snowflakeConn{rest: sr}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := sc.Ping(ctx)
	assertErrIsE(t, err, context.Canceled, "ping should stop when the caller's context is canceled")
}

func TestUnitPingDiscardsUnrecoverableSession(t *testing.T) {
	testcases := []struct {
		name           string
		body           string
		renewErr       error
		expectBadConn  bool
		expectedNumber int
	}{
		{name: "session gone", body: heartbeatRejectedBody("390111"), expectBadConn: true, expectedNumber: ErrSessionGone},
		{name: "session closed", body: heartbeatRejectedBody("390117"), expectBadConn: true, expectedNumber: errSessionClosed},
		{name: "master token expired during renewal", body: heartbeatSessionExpiredBody, renewErr: &SnowflakeError{Number: errMasterTokenExpired}, expectBadConn: true, expectedNumber: errMasterTokenExpired},
		{name: "other heartbeat failure", body: heartbeatRejectedBody("390100"), expectedNumber: 390100},
		{name: "transport failure", body: ""},
	}
	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			sr := newHeartbeatTestRestful(&heartbeatServerMock{bodies: []string{tc.body}}, func(context.Context, *snowflakeRestful, time.Duration) error {
				return tc.renewErr
			})
			if tc.body == "" {
				sr.FuncPost = postTestError
			}
			sc := &snowflakeConn{rest: sr}

			err := sc.Ping(context.Background())
			assertNotNilF(t, err, "ping should fail")
			if tc.expectBadConn {
				assertErrIsE(t, err, driver.ErrBadConn, "unrecoverable session should return ErrBadConn")
			} else {
				assertFalseE(t, errors.Is(err, driver.ErrBadConn), "recoverable failure should not return ErrBadConn")
			}
			if tc.expectedNumber != 0 {
				var driverErr *SnowflakeError
				assertErrorsAsF(t, err, &driverErr)
				assertEqualE(t, driverErr.Number, tc.expectedNumber, "server code should stay available to callers")
			}
		})
	}
}

// goneSessionConnector opens connections whose heartbeat reports the session gone and whose logout blocks.
type goneSessionConnector struct {
	releaseLogout chan struct{}
	logouts       atomic.Int32
}

func (c *goneSessionConnector) Connect(context.Context) (driver.Conn, error) {
	sr := newHeartbeatTestRestful(&heartbeatServerMock{bodies: []string{heartbeatRejectedBody("390111")}}, nil)
	sr.FuncCloseSession = func(context.Context, *snowflakeRestful, time.Duration) error {
		c.logouts.Add(1)
		<-c.releaseLogout
		return nil
	}
	return &snowflakeConn{
		ctx:       context.Background(),
		cfg:       &Config{},
		rest:      sr,
		telemetry: testTelemetry,
	}, nil
}

func (c *goneSessionConnector) Driver() driver.Driver {
	return SnowflakeDriver{}
}

func TestUnitDBPingEvictsGoneSessionWithoutLogout(t *testing.T) {
	connector := &goneSessionConnector{releaseLogout: make(chan struct{})}
	defer close(connector.releaseLogout)
	db := sql.OpenDB(connector)
	defer db.Close()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- db.PingContext(ctx)
	}()

	var err error
	timedOut := false
	select {
	case err = <-done:
	case <-time.After(5 * time.Second):
		timedOut = true
	}
	assertFalseF(t, timedOut, "PingContext blocked past its deadline while closing a gone session")
	assertErrIsE(t, err, driver.ErrBadConn, "ping should report the bad connection")
	var driverErr *SnowflakeError
	assertErrorsAsF(t, err, &driverErr)
	assertEqualE(t, driverErr.Number, ErrSessionGone)
	assertEqualE(t, connector.logouts.Load(), int32(0), "gone session should not be logged out")
	assertEqualE(t, db.Stats().OpenConnections, 0, "gone session should be evicted from the pool")
}

func TestUnitPingWithoutRest(t *testing.T) {
	sc := &snowflakeConn{}
	assertErrIsE(t, sc.Ping(context.Background()), driver.ErrBadConn, "ping without rest should return ErrBadConn")
}

func TestHeartbeatStartAndStop(t *testing.T) {
	customDsn := dsn + "&client_session_keep_alive=true"
	config, err := ParseDSN(customDsn)
	assertNilF(t, err, "failed to parse dsn")
	driver := SnowflakeDriver{}
	db, err := driver.OpenWithConfig(context.Background(), *config)
	assertNilF(t, err, "failed to open with config")

	conn, ok := db.(*snowflakeConn)
	assertTrueF(t, ok, "connection should be snowflakeConn")
	assertNotNilF(t, conn.rest, "heartbeat should not be nil")
	assertNotNilF(t, conn.rest.HeartBeat, "heartbeat should not be nil")

	err = db.Close()
	assertNilF(t, err, "should not cause error in Close")
	assertNilF(t, conn.rest.HeartBeat, "heartbeat should be nil")
}

func TestHeartbeatIntervalLowerThanMin(t *testing.T) {
	sr := &snowflakeRestful{
		FuncPost:         postTestRenew,
		FuncRenewSession: renewSessionTest,
		TokenAccessor:    getSimpleTokenAccessor(),
		RequestTimeout:   0,
	}
	heartbeat := newHeartBeat(sr, minHeartBeatInterval-1*time.Second)
	assertEqualF(t, heartbeat.heartbeatInterval, minHeartBeatInterval, "heartbeat interval should be set to min")
}

func TestHeartbeatIntervalHigherThanMax(t *testing.T) {
	sr := &snowflakeRestful{
		FuncPost:         postTestRenew,
		FuncRenewSession: renewSessionTest,
		TokenAccessor:    getSimpleTokenAccessor(),
		RequestTimeout:   0,
	}
	heartbeat := newHeartBeat(sr, maxHeartBeatInterval+1*time.Second)
	assertEqualF(t, heartbeat.heartbeatInterval, maxHeartBeatInterval, "heartbeat interval should be set to max")
}
