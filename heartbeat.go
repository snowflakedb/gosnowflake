package gosnowflake

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

const (
	minHeartBeatInterval     = 900 * time.Second
	maxHeartBeatInterval     = 3600 * time.Second
	defaultHeartBeatInterval = 3600 * time.Second
)

func newDefaultHeartBeat(restful *snowflakeRestful) *heartbeat {
	return newHeartBeat(restful, defaultHeartBeatInterval)
}

func newHeartBeat(restful *snowflakeRestful, heartbeatInterval time.Duration) *heartbeat {
	logger.Debugf("Using heartbeat with custom interval: %v", heartbeatInterval)
	if heartbeatInterval < minHeartBeatInterval {
		logger.Warnf("Heartbeat interval %v is less than minimum %v, using minimum", heartbeatInterval, minHeartBeatInterval)
		heartbeatInterval = minHeartBeatInterval
	} else if heartbeatInterval > maxHeartBeatInterval {
		logger.Warnf("Heartbeat interval %v is greater than maximum %v, using maximum", heartbeatInterval, maxHeartBeatInterval)
		heartbeatInterval = maxHeartBeatInterval
	}

	return &heartbeat{
		restful:           restful,
		heartbeatInterval: heartbeatInterval,
	}
}

type heartbeat struct {
	restful      *snowflakeRestful
	shutdownChan chan bool

	heartbeatInterval time.Duration
}

func (hc *heartbeat) run() {
	_, _, sessionID := safeGetTokens(hc.restful)
	ctx := context.WithValue(context.Background(), SFSessionIDKey, sessionID)
	hbTicker := time.NewTicker(hc.heartbeatInterval)
	defer hbTicker.Stop()
	for {
		select {
		case <-hbTicker.C:
			err := hc.heartbeatMain()
			if err != nil {
				logger.WithContext(ctx).Errorf("failed to heartbeat: %v", err)
			}
		case <-hc.shutdownChan:
			logger.WithContext(ctx).Info("stopping heartbeat")
			return
		}
	}
}

func (hc *heartbeat) start() {
	_, _, sessionID := safeGetTokens(hc.restful)
	ctx := context.WithValue(context.Background(), SFSessionIDKey, sessionID)
	hc.shutdownChan = make(chan bool)
	go hc.run()
	logger.WithContext(ctx).Info("heartbeat started")
}

func (hc *heartbeat) stop() {
	_, _, sessionID := safeGetTokens(hc.restful)
	ctx := context.WithValue(context.Background(), SFSessionIDKey, sessionID)
	hc.shutdownChan <- true
	close(hc.shutdownChan)
	logger.WithContext(ctx).Info("heartbeat stopped")
}

// Session errors that renewing the session token cannot fix.
const (
	errSessionClosed       = 390117
	errMasterTokenNotFound = 390113
	errMasterTokenExpired  = 390114
	errMasterTokenInvalid  = 390115
)

func (hc *heartbeat) heartbeatMain() error {
	_, _, sessionID := safeGetTokens(hc.restful)
	ctx := context.WithValue(context.Background(), SFSessionIDKey, sessionID)
	logger.WithContext(ctx).Info("Heartbeating!")
	return sendHeartbeat(ctx, hc.restful)
}

// isUnrecoverableSessionError reports whether err means the session is gone for good,
// so the connection must be discarded.
func isUnrecoverableSessionError(err error) bool {
	var sfErr *SnowflakeError
	if !errors.As(err, &sfErr) {
		return false
	}
	switch sfErr.Number {
	case ErrSessionGone, errSessionClosed, errMasterTokenNotFound, errMasterTokenExpired, errMasterTokenInvalid:
		return true
	}
	return false
}

type heartbeatResponse struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Success bool   `json:"success"`
}

// sendHeartbeat calls the session heartbeat endpoint. Unlike a query, it leaves no trace in the query history.
// An expired session token is renewed and the heartbeat is sent once more with the new token.
func sendHeartbeat(ctx context.Context, sr *snowflakeRestful) error {
	_, _, sessionID := safeGetTokens(sr)
	ctx = context.WithValue(ctx, SFSessionIDKey, sessionID)
	respd, token, err := postHeartbeatRetryingTruncated(ctx, sr)
	if err != nil {
		return err
	}
	if respd.Code == sessionExpiredCode {
		logger.WithContext(ctx).Info("Snowflake returned 'session expired', trying to renew expired token.")
		if err = sr.renewExpiredSessionToken(ctx, sr.RequestTimeout, token); err != nil {
			return err
		}
		if err = ctx.Err(); err != nil {
			return err
		}
		if respd, _, err = postHeartbeatRetryingTruncated(ctx, sr); err != nil {
			return err
		}
	}
	// The session token is renewed at most once, so an expiry on the second heartbeat is a failure even when success is true.
	if !respd.Success || respd.Code == sessionExpiredCode {
		number, convErr := strconv.Atoi(respd.Code)
		if convErr != nil {
			number = ErrFailedToHeartbeat
		}
		return &SnowflakeError{
			Number:   number,
			SQLState: SQLStateConnectionFailure,
			Message:  fmt.Sprintf("Failed to heartbeat. code: %v, message: %v", respd.Code, respd.Message),
		}
	}
	return nil
}

// postHeartbeatRetryingTruncated retries once when an HTTP 200 body ends partway through the JSON,
// which the HTTP retry layer cannot recover because it has already accepted the response.
func postHeartbeatRetryingTruncated(ctx context.Context, sr *snowflakeRestful) (*heartbeatResponse, string, error) {
	respd, token, err := postHeartbeat(ctx, sr)
	if errors.Is(err, io.ErrUnexpectedEOF) {
		logger.WithContext(ctx).Warnf("incomplete heartbeat response body, retrying: %v", err)
		return postHeartbeat(ctx, sr)
	}
	return respd, token, err
}

// postHeartbeat sends a single heartbeat request and returns the decoded response with the session token it used.
func postHeartbeat(ctx context.Context, sr *snowflakeRestful) (*heartbeatResponse, string, error) {
	params := &url.Values{}
	params.Set(requestIDKey, NewUUID().String())
	params.Set(requestGUIDKey, NewUUID().String())
	headers := getHeaders()
	token, _, _ := safeGetTokens(sr)
	logger.WithContext(ctx).Debug("sending heartbeat")
	headers[headerAuthorizationKey] = fmt.Sprintf(headerSnowflakeToken, token)

	fullURL := sr.getFullURL(heartBeatPath, params)
	resp, err := sr.FuncPost(ctx, sr, fullURL, headers, nil, sr.RequestTimeout, defaultTimeProvider, nil)
	if err != nil {
		return nil, token, err
	}
	defer func() {
		if closeErr := resp.Body.Close(); closeErr != nil {
			logger.WithContext(ctx).Warnf("failed to close response body for %v. err: %v", fullURL, closeErr)
		}
	}()
	if resp.StatusCode == http.StatusOK {
		var respd heartbeatResponse
		if err = decodeJSONBody(resp.Body, &respd); err != nil {
			logger.WithContext(ctx).Errorf("failed to decode heartbeat response JSON. err: %v", err)
			return nil, token, err
		}
		return &respd, token, nil
	}
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		logger.WithContext(ctx).Errorf("failed to extract HTTP response body. err: %v", err)
		return nil, token, err
	}
	logger.WithContext(ctx).Debugf("HTTP: %v, URL: %v, Body: %v", resp.StatusCode, fullURL, b)
	logger.WithContext(ctx).Debugf("Header names: %v", headerNames(resp.Header))
	return nil, token, &SnowflakeError{
		Number:   ErrFailedToHeartbeat,
		SQLState: SQLStateConnectionFailure,
		Message:  "Failed to heartbeat.",
	}
}
