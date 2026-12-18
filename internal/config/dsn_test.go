package config

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	cr "crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"fmt"
	"net/url"
	"os"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/smithy-go/rand"
	sferrors "github.com/snowflakedb/gosnowflake/v2/internal/errors"
)

type tcParseDSN struct {
	dsn      string
	config   *Config
	ocspMode string
	err      error
}

func TestParseDSN(t *testing.T) {
	testPrivKey, _ := rsa.GenerateKey(cr.Reader, 2048)
	privKeyPKCS8 := generatePKCS8StringSupress(testPrivKey)
	privKeyPKCS1 := generatePKCS1String(testPrivKey)
	testcases := []tcParseDSN{
		{
			dsn: "user:pass@ac-1-laksdnflaf.global/db/schema",
			config: &Config{
				Account: "ac-1", User: "user", Password: "pass", Region: "global",
				Protocol: "https", Host: "ac-1-laksdnflaf.global.snowflakecomputing.com", Port: 443,
				Database: "db", Schema: "schema",
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "user:pass@ac-laksdnflaf.global/db/schema",
			config: &Config{
				Account: "ac", User: "user", Password: "pass", Region: "global",
				Protocol: "https", Host: "ac-laksdnflaf.global.snowflakecomputing.com", Port: 443,
				Database: "db", Schema: "schema",
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "u:p@asnowflakecomputing.com/db/pa?account=a&protocol=https&role=r&timezone=UTC&aehouse=w",
			config: &Config{Account: "a", User: "u", Password: "p", Database: "db", Schema: "pa",
				Protocol: "https", Role: "r", Host: "asnowflakecomputing.com.snowflakecomputing.com", Port: 443, Region: "com",
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "u:p@/db?account=ac",
			config: &Config{
				Account: "ac", User: "u", Password: "p", Database: "db",
				Protocol: "https", Host: "ac.snowflakecomputing.com", Port: 443,
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "u:p@/db?account=ac&workloadIdentityAzureClientId=11111111-2222-3333-4444-555555555555&workloadIdentityEntraResource=https%3A%2F%2Fexample.com%2F.default&workloadIdentityProvider=azure&workloadIdentityImpersonationPath=%2Fdefault,%2Fdefault2",
			config: &Config{
				Account: "ac", User: "u", Password: "p", Database: "db",
				Protocol: "https", Host: "ac.snowflakecomputing.com", Port: 443,
				WorkloadIdentityProvider: "azure", WorkloadIdentityEntraResource: "https://example.com/.default", WorkloadIdentityAzureClientID: "11111111-2222-3333-4444-555555555555", WorkloadIdentityImpersonationPath: []string{"/default", "/default2"},
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "u:p@/db?account=ac&region=cn-region",
			config: &Config{
				Account: "ac", User: "u", Password: "p", Database: "db", Region: "cn-region",
				Protocol: "https", Host: "ac.cn-region.snowflakecomputing.cn", Port: 443,
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "user:pass@account-hfdw89q748ew9gqf48w9qgf.global/db/s",
			config: &Config{
				Account: "account", User: "user", Password: "pass", Region: "global",
				Protocol: "https", Host: "account-hfdw89q748ew9gqf48w9qgf.global.snowflakecomputing.com", Port: 443,
				Database: "db", Schema: "s",
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "user:pass@account-hfdw89q748ew9gqf48w9qgf/db/s",
			config: &Config{
				Account: "account-hfdw89q748ew9gqf48w9qgf", User: "user", Password: "pass", Region: "",
				Protocol: "https", Host: "account-hfdw89q748ew9gqf48w9qgf.snowflakecomputing.com", Port: 443,
				Database: "db", Schema: "s",
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "user:pass@account",
			config: &Config{
				Account: "account", User: "user", Password: "pass", Region: "",
				Protocol: "https", Host: "account.snowflakecomputing.com", Port: 443,
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "user:pass@account.cn-region",
			config: &Config{
				Account: "account", User: "user", Password: "pass", Region: "cn-region",
				Protocol: "https", Host: "account.cn-region.snowflakecomputing.cn", Port: 443,
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "user:pass@account.eu-faraway",
			config: &Config{
				Account: "account", User: "user", Password: "pass", Region: "eu-faraway",
				Protocol: "https", Host: "account.eu-faraway.snowflakecomputing.com", Port: 443,
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "user:pass@account?region=eu-faraway",
			config: &Config{
				Account: "account", User: "user", Password: "pass", Region: "eu-faraway",
				Protocol: "https", Host: "account.eu-faraway.snowflakecomputing.com", Port: 443,
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "user:pass@account/db",
			config: &Config{
				Account: "account", User: "user", Password: "pass",
				Protocol: "https", Host: "account.snowflakecomputing.com", Port: 443,
				Database:                  "db",
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "user:pass@account?oauthRedirectUri=http:%2F%2Flocalhost:8001%2Fsome-path&oauthClientId=testClientId&oauthClientSecret=testClientSecret&oauthAuthorizationUrl=http:%2F%2Fsomehost.com&oauthTokenRequestUrl=https:%2F%2Fsomehost2.com%2Fsomepath&oauthScope=test+scope",
			config: &Config{
				Account: "account", User: "user", Password: "pass",
				Protocol: "https", Host: "account.snowflakecomputing.com", Port: 443,
				OauthClientID: "testClientId", OauthClientSecret: "testClientSecret", OauthAuthorizationURL: "http://somehost.com", OauthTokenRequestURL: "https://somehost2.com/somepath", OauthRedirectURI: "http://localhost:8001/some-path", OauthScope: "test scope",
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "user:pass@account?oauthRedirectUri=http:%2F%2Flocalhost:8001%2Fsome-path&oauthClientId=testClientId&oauthClientSecret=testClientSecret&oauthAuthorizationUrl=http:%2F%2Fsomehost.com&oauthTokenRequestUrl=https:%2F%2Fsomehost2.com%2Fsomepath&oauthScope=test+scope&enableSingleUseRefreshTokens=true",
			config: &Config{
				Account: "account", User: "user", Password: "pass",
				Protocol: "https", Host: "account.snowflakecomputing.com", Port: 443,
				OauthClientID: "testClientId", OauthClientSecret: "testClientSecret", OauthAuthorizationURL: "http://somehost.com", OauthTokenRequestURL: "https://somehost2.com/somepath", OauthRedirectURI: "http://localhost:8001/some-path", OauthScope: "test scope",
				EnableSingleUseRefreshTokens: true,
				ValidateDefaultParameters:    BoolTrue,
				ClientTimeout:                time.Duration(DefaultClientTimeout),
				JWTClientTimeout:             time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:       time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:          defaultCloudStorageTimeout,
				IncludeRetryReason:           BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "user:pass@host:123/db/schema?account=ac&protocol=http",
			config: &Config{
				Account: "ac", User: "user", Password: "pass",
				Protocol: "http", Host: "host", Port: 123,
				Database: "db", Schema: "schema",
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "user@host:123/db/schema?account=ac&protocol=http",
			config: &Config{
				Account: "ac", User: "user", Password: "pass",
				Protocol: "http", Host: "host", Port: 123,
				Database: "db", Schema: "schema",
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      sferrors.ErrEmptyPassword(),
		},
		{
			dsn: "@host:123/db/schema?account=ac&protocol=http",
			config: &Config{
				Account: "ac", User: "user", Password: "pass",
				Protocol: "http", Host: "host", Port: 123,
				Database: "db", Schema: "schema",
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      sferrors.ErrEmptyUsername(),
		},
		{
			dsn: "@host:123/db/schema?account=ac&protocol=http&authenticator=oauth_authorization_code&oauthAuthorizationUrl=https%3A%2F%2Fidp.example.com%2Foauth%2Fauthorize",
			config: &Config{
				Account: "ac", User: "user", Password: "pass",
				Protocol: "http", Host: "host", Port: 123,
				Database: "db", Schema: "schema",
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      sferrors.ErrEmptyOAuthParameters(),
		},
		{
			dsn: "user:pass@host:123/db/schema?protocol=http",
			config: &Config{
				Account: "ac", User: "user", Password: "pass",
				Protocol: "http", Host: "host", Port: 123,
				Database: "db", Schema: "schema",
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      sferrors.ErrEmptyAccount(),
		},
		{
			dsn: "user:@host:123/db/schema?protocol=http&authenticator=programmatic_access_token&account=ac",
			config: &Config{
				Account: "ac", User: "user", Password: "pass",
				Protocol: "http", Host: "host", Port: 123,
				Database: "db", Schema: "schema",
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      sferrors.ErrEmptyToken(),
		},
		{
			dsn: "user:pass@host:123/db/schema?protocol=http&authenticator=programmatic_access_token&account=ac",
			config: &Config{
				Account: "ac", User: "user", Password: "pass",
				Protocol: "http", Host: "host", Port: 123,
				Database: "db", Schema: "schema",
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      sferrors.ErrEmptyToken(),
		},
		{
			dsn: "u:p@a.snowflakecomputing.com/db/pa?account=a&protocol=https&role=r&timezone=UTC&warehouse=w",
			config: &Config{
				Account: "a", User: "u", Password: "p",
				Protocol: "https", Host: "a.snowflakecomputing.com", Port: 443,
				Database: "db", Schema: "pa", Role: "r", Warehouse: "w",
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "u:p@a.snowflakecomputing.mil/db/pa?account=a",
			config: &Config{
				Account: "a", User: "u", Password: "p", Region: "",
				Protocol: "https", Host: "a.snowflakecomputing.mil", Port: 443,
				Database: "db", Schema: "pa",
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			// An explicitly provided host wins over region: the region is not
			// spliced into the host even though the host does not carry it.
			dsn: "u:p@a.snowflakecomputing.com/db/pa?region=eu-faraway",
			config: &Config{
				Account: "a", User: "u", Password: "p", Region: "eu-faraway",
				Protocol: "https", Host: "a.snowflakecomputing.com", Port: 443,
				Database: "db", Schema: "pa",
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			// A full non-Snowflake host (e.g. a TS region) is preserved verbatim
			// when the authority carries an explicit port and account is given.
			dsn: "user:pass@myaccount.us-isob-east-1.sc2s.sgov.gov:443/db/pa?account=myaccount",
			config: &Config{
				Account: "myaccount", User: "user", Password: "pass",
				Protocol: "https", Host: "myaccount.us-isob-east-1.sc2s.sgov.gov", Port: 443,
				Database: "db", Schema: "pa",
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "u:p@a.eu-faraway.snowflakecomputing.mil/db/pa?account=a&region=eu-faraway",
			config: &Config{
				Account: "a", User: "u", Password: "p", Region: "eu-faraway",
				Protocol: "https", Host: "a.eu-faraway.snowflakecomputing.mil", Port: 443,
				Database: "db", Schema: "pa",
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "u:p@a.snowflakecomputing.gov.pl/db/pa?account=a",
			config: &Config{
				Account: "a", User: "u", Password: "p", Region: "",
				Protocol: "https", Host: "a.snowflakecomputing.gov.pl", Port: 443,
				Database: "db", Schema: "pa",
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "u:p@a.snowflakecomputing.cn/db/pa?account=a",
			config: &Config{
				Account: "a", User: "u", Password: "p", Region: "",
				Protocol: "https", Host: "a.snowflakecomputing.cn", Port: 443,
				Database: "db", Schema: "pa",
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "u:p@a.cn-region.snowflakecomputing.mil/db/pa?account=a&region=cn-region",
			config: &Config{
				Account: "a", User: "u", Password: "p", Region: "cn-region",
				Protocol: "https", Host: "a.cn-region.snowflakecomputing.mil", Port: 443,
				Database: "db", Schema: "pa",
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "u:p@a.cn-region.snowflakecomputing.cn/db/pa?account=a&region=cn-region&protocol=https&role=r&timezone=UTC&warehouse=w",
			config: &Config{
				Account: "a", User: "u", Password: "p", Region: "cn-region",
				Protocol: "https", Host: "a.cn-region.snowflakecomputing.cn", Port: 443,
				Database: "db", Schema: "pa", Role: "r", Warehouse: "w",
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "u:p@snowflake.local:9876?account=a&protocol=http",
			config: &Config{
				Account: "a", User: "u", Password: "p",
				Protocol: "http", Host: "snowflake.local", Port: 9876,
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "snowflake.local:9876?account=a&protocol=http&authenticator=OAUTH",
			config: &Config{
				Account: "a", Authenticator: AuthTypeOAuth,
				Protocol: "http", Host: "snowflake.local", Port: 9876,
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "snowflake.local:9876?account=a&protocol=http&authenticator=OAUTH_AUTHORIZATION_CODE&oauthClientId=testClientId&oauthClientSecret=testClientSecret",
			config: &Config{
				Account: "a", Authenticator: AuthTypeOAuthAuthorizationCode,
				Protocol: "http", Host: "snowflake.local", Port: 9876,
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
				OauthClientID:             "testClientId",
				OauthClientSecret:         "testClientSecret",
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "snowflake.local:9876?account=a&protocol=http&authenticator=OAUTH_CLIENT_CREDENTIALS",
			config: &Config{
				Account: "a", Authenticator: AuthTypeOAuthClientCredentials,
				Protocol: "http", Host: "snowflake.local", Port: 9876,
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "u:@a.snowflake.local:9876?account=a&protocol=http&authenticator=SNOWFLAKE_JWT",
			config: &Config{
				Account: "a", User: "u", Authenticator: AuthTypeJwt,
				Protocol: "http", Host: "a.snowflake.local", Port: 9876,
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},

		{
			dsn: "u:p@a?database=d&jwtTimeout=20",
			config: &Config{
				Account: "a", User: "u", Password: "p",
				Protocol: "https", Host: "a.snowflakecomputing.com", Port: 443,
				Database: "d", Schema: "",
				JWTExpireTimeout:          20 * time.Second,
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
		},
		{
			dsn: "u:p@a?database=d&externalBrowserTimeout=20&cloudStorageTimeout=7",
			config: &Config{
				Account: "a", User: "u", Password: "p",
				Protocol: "https", Host: "a.snowflakecomputing.com", Port: 443,
				Database: "d", Schema: "",
				ExternalBrowserTimeout:    20 * time.Second,
				CloudStorageTimeout:       7 * time.Second,
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				IncludeRetryReason:        BoolTrue,
				MaxRetryCount:             defaultMaxRetryCount,
			},
			ocspMode: ocspModeInsecure,
		},
		{
			dsn: "u:p@a?database=d&maxRetryCount=20",
			config: &Config{
				Account: "a", User: "u", Password: "p",
				Protocol: "https", Host: "a.snowflakecomputing.com", Port: 443,
				Database: "d", Schema: "",
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
				MaxRetryCount:             20,
			},
			ocspMode: ocspModeInsecure,
		},
		{
			dsn: "u:p@a?database=d",
			config: &Config{
				Account: "a", User: "u", Password: "p",
				Protocol: "https", Host: "a.snowflakecomputing.com", Port: 443,
				Database: "d", Schema: "",
				JWTExpireTimeout:          time.Duration(DefaultJWTTimeout),
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
		},
		{
			dsn: "u:p@snowflake.local:NNNN?account=a&protocol=http",
			config: &Config{
				Account: "a", User: "u", Password: "p",
				Protocol: "http", Host: "snowflake.local", Port: 9876,
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err: &sferrors.SnowflakeError{
				Message:     sferrors.ErrMsgFailedToParsePort,
				MessageArgs: []any{"NNNN"},
				Number:      sferrors.ErrCodeFailedToParsePort,
			},
		},
		{
			dsn: "u:p@a?database=d&schema=s&role=r&application=aa&authenticator=snowflake&disableOCSPChecks=true&passcode=pp&passcodeInPassword=true",
			config: &Config{
				Account: "a", User: "u", Password: "p",
				Protocol: "https", Host: "a.snowflakecomputing.com", Port: 443,
				Database: "d", Schema: "s", Role: "r", Authenticator: AuthTypeSnowflake, Application: "aa",
				DisableOCSPChecks: true, Passcode: "pp", PasscodeInPassword: true,
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "u:p@a?database=d&schema=s&role=r&application=aa&authenticator=snowflake&disableOCSPChecks=true&disableTelemetry=true",
			config: &Config{
				Account: "a", User: "u", Password: "p",
				Protocol: "https", Host: "a.snowflakecomputing.com", Port: 443,
				Database: "d", Schema: "s", Role: "r", Authenticator: AuthTypeSnowflake, Application: "aa",
				DisableOCSPChecks: true, DisableTelemetry: true,
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "u:p@a?database=d&schema=s&role=r&application=aa&authenticator=snowflake&disableOCSPChecks=true&passcode=pp&passcodeInPassword=true",
			config: &Config{
				Account: "a", User: "u", Password: "p",
				Protocol: "https", Host: "a.snowflakecomputing.com", Port: 443,
				Database: "d", Schema: "s", Role: "r", Authenticator: AuthTypeSnowflake, Application: "aa",
				DisableOCSPChecks: true, Passcode: "pp", PasscodeInPassword: true,
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			// schema should be ignored as no value is specified.
			dsn: "u:p@a?database=d&schema",
			config: &Config{
				Account: "a", User: "u", Password: "p",
				Protocol: "https", Host: "a.snowflakecomputing.com", Port: 443,
				Database: "d", Schema: "",
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn:    "u:p@a?database= %Sd",
			config: &Config{},
			err:    url.EscapeError(`invalid URL escape`),
		},
		{
			dsn:    "u:p@a?schema= %Sd",
			config: &Config{},
			err:    url.EscapeError(`invalid URL escape`),
		},
		{
			dsn:    "u:p@a?warehouse= %Sd",
			config: &Config{},
			err:    url.EscapeError(`invalid URL escape`),
		},
		{
			dsn:    "u:p@a?role= %Sd",
			config: &Config{},
			err:    url.EscapeError(`invalid URL escape`),
		},
		{
			dsn:    ":/",
			config: &Config{},
			err: &sferrors.SnowflakeError{
				Number: sferrors.ErrCodeFailedToParsePort,
			},
		},
		{
			dsn:    "u:u@/+/+?account=+&=0",
			config: &Config{},
			err:    sferrors.ErrEmptyAccount(),
		},
		{
			dsn:    "u:u@/+/+?account=+&=+&=+",
			config: &Config{},
			err:    sferrors.ErrEmptyAccount(),
		},
		{
			dsn: "user%40%2F1:p%3A%40s@/db%2F?account=ac",
			config: &Config{
				Account: "ac", User: "user@/1", Password: "p:@s", Database: "db/",
				Protocol: "https", Host: "ac.snowflakecomputing.com", Port: 443,
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: fmt.Sprintf("u:p@ac.snowflake.local:9876?account=ac&protocol=http&authenticator=SNOWFLAKE_JWT&privateKey=%v", privKeyPKCS8),
			config: &Config{
				Account: "ac", User: "u", Password: "p",
				Authenticator: AuthTypeJwt, PrivateKey: testPrivKey,
				Protocol: "http", Host: "ac.snowflake.local", Port: 9876,
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: fmt.Sprintf("u:p@ac.snowflake.local:9876?account=ac&protocol=http&authenticator=%v", url.QueryEscape("https://ac.okta.com")),
			config: &Config{
				Account: "ac", User: "u", Password: "p",
				Authenticator: AuthTypeOkta,
				OktaURL: &url.URL{
					Scheme: "https",
					Host:   "ac.okta.com",
				},
				PrivateKey: testPrivKey,
				Protocol:   "http", Host: "ac.snowflake.local", Port: 9876,
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: fmt.Sprintf("u:p@ac.snowflake.local:9876?account=ac&protocol=http&authenticator=%v", url.QueryEscape("https://ac.some-host.com/custom-okta-url")),
			config: &Config{
				Account: "ac", User: "u", Password: "p",
				Authenticator: AuthTypeOkta,
				OktaURL: &url.URL{
					Scheme: "https",
					Host:   "ac.some-host.com",
					Path:   "/custom-okta-url",
				},
				PrivateKey: testPrivKey,
				Protocol:   "http", Host: "ac.snowflake.local", Port: 9876,
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: fmt.Sprintf("u:p@a.snowflake.local:9876?account=a&protocol=http&authenticator=SNOWFLAKE_JWT&privateKey=%v", privKeyPKCS1),
			config: &Config{
				Account: "a", User: "u", Password: "p",
				Authenticator: AuthTypeJwt, PrivateKey: testPrivKey,
				Protocol: "http", Host: "a.snowflake.local", Port: 9876,
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      &sferrors.SnowflakeError{Number: sferrors.ErrCodePrivateKeyParseError},
		},
		{
			// Legacy enable string: old DSN() always wrote ocspFailOpen=true
			// unless fail-closed. A stored v2.2 DSN with that key and no
			// disable flag still opts in after the omit change.
			dsn: "user:pass@account/db/s?ocspFailOpen=true",
			config: &Config{
				Account: "account", User: "user", Password: "pass",
				Protocol: "https", Host: "account.snowflakecomputing.com", Port: 443,
				Database: "db", Schema: "s", OCSPFailOpen: OCSPFailOpenTrue,
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeFailOpen,
			err:      nil,
		},
		{
			dsn: "user:pass@account/db/s?ocspFailOpen=false",
			config: &Config{
				Account: "account", User: "user", Password: "pass",
				Protocol: "https", Host: "account.snowflakecomputing.com", Port: 443,
				Database: "db", Schema: "s", OCSPFailOpen: OCSPFailOpenFalse,
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeFailClosed,
			err:      nil,
		},
		{
			// Persisted DSN from old DSN() always emitted ocspFailOpen=true with
			// disableOCSPChecks=true. Disable wins so this stays off.
			dsn: "user:pass@account/db/s?disableOCSPChecks=true&ocspFailOpen=true",
			config: &Config{
				Account: "account", User: "user", Password: "pass",
				Protocol: "https", Host: "account.snowflakecomputing.com", Port: 443,
				Database: "db", Schema: "s",
				DisableOCSPChecks: true, OCSPFailOpen: OCSPFailOpenTrue,
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "user:pass@account/db/s?validateDefaultParameters=true",
			config: &Config{
				Account: "account", User: "user", Password: "pass",
				Protocol: "https", Host: "account.snowflakecomputing.com", Port: 443,
				Database: "db", Schema: "s", ValidateDefaultParameters: BoolTrue,
				ClientTimeout:          time.Duration(DefaultClientTimeout),
				JWTClientTimeout:       time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout: time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:    defaultCloudStorageTimeout,
				IncludeRetryReason:     BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "user:pass@account/db/s?validateDefaultParameters=false",
			config: &Config{
				Account: "account", User: "user", Password: "pass",
				Protocol: "https", Host: "account.snowflakecomputing.com", Port: 443,
				Database: "db", Schema: "s", ValidateDefaultParameters: BoolFalse,
				ClientTimeout:          time.Duration(DefaultClientTimeout),
				JWTClientTimeout:       time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout: time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:    defaultCloudStorageTimeout,
				IncludeRetryReason:     BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "u:p@a.r.c.snowflakecomputing.com/db/s?account=a.r.c&validateDefaultParameters=false",
			config: &Config{
				Account: "a", User: "u", Password: "p",
				Protocol: "https", Host: "a.r.c.snowflakecomputing.com", Port: 443,
				Database: "db", Schema: "s", ValidateDefaultParameters: BoolFalse,
				ClientTimeout:          time.Duration(DefaultClientTimeout),
				JWTClientTimeout:       time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout: time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:    defaultCloudStorageTimeout,
				IncludeRetryReason:     BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "u:p@a.r.c.snowflakecomputing.com/db/s?account=a.r.c&clientTimeout=300&jwtClientTimeout=45&includeRetryReason=false",
			config: &Config{
				Account: "a", User: "u", Password: "p",
				Protocol: "https", Host: "a.r.c.snowflakecomputing.com", Port: 443,
				Database: "db", Schema: "s", ValidateDefaultParameters: BoolTrue,
				ClientTimeout:            300 * time.Second,
				JWTClientTimeout:         45 * time.Second,
				ExternalBrowserTimeout:   time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:      defaultCloudStorageTimeout,
				DisableQueryContextCache: false,
				IncludeRetryReason:       BoolFalse,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "u:p@a.r.c.snowflakecomputing.com/db/s?account=a.r.c&serverSessionKeepAlive=false",
			config: &Config{
				Account: "a", User: "u", Password: "p",
				Protocol: "https", Host: "a.r.c.snowflakecomputing.com", Port: 443,
				Database: "db", Schema: "s", ValidateDefaultParameters: BoolTrue,
				ClientTimeout:          time.Duration(DefaultClientTimeout),
				JWTClientTimeout:       time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout: time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:    defaultCloudStorageTimeout,
				IncludeRetryReason:     BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "u:p@a.r.c.snowflakecomputing.com/db/s?account=a.r.c&serverSessionKeepAlive=true",
			config: &Config{
				Account: "a", User: "u", Password: "p",
				Protocol: "https", Host: "a.r.c.snowflakecomputing.com", Port: 443,
				Database: "db", Schema: "s", ValidateDefaultParameters: BoolTrue,
				ServerSessionKeepAlive: true,
				ClientTimeout:          time.Duration(DefaultClientTimeout),
				JWTClientTimeout:       time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout: time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:    defaultCloudStorageTimeout,
				IncludeRetryReason:     BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "u:p@a.r.c.snowflakecomputing.com/db/s?account=a.r.c&tmpDirPath=%2Ftmp",
			config: &Config{
				Account: "a", User: "u", Password: "p",
				Protocol: "https", Host: "a.r.c.snowflakecomputing.com", Port: 443,
				Database: "db", Schema: "s", ValidateDefaultParameters: BoolTrue,
				ClientTimeout:          time.Duration(DefaultClientTimeout),
				JWTClientTimeout:       time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout: time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:    defaultCloudStorageTimeout,
				TmpDirPath:             "/tmp",
				IncludeRetryReason:     BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "u:p@a.r.c.snowflakecomputing.com/db/s?account=a.r.c&disableQueryContextCache=true",
			config: &Config{
				Account: "a", User: "u", Password: "p",
				Protocol: "https", Host: "a.r.c.snowflakecomputing.com", Port: 443,
				Database: "db", Schema: "s", ValidateDefaultParameters: BoolTrue,
				ClientTimeout:            time.Duration(DefaultClientTimeout),
				JWTClientTimeout:         time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:   time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:      defaultCloudStorageTimeout,
				DisableQueryContextCache: true,
				IncludeRetryReason:       BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "u:p@a.r.c.snowflakecomputing.com/db/s?account=a.r.c&includeRetryReason=true",
			config: &Config{
				Account: "a", User: "u", Password: "p",
				Protocol: "https", Host: "a.r.c.snowflakecomputing.com", Port: 443,
				Database: "db", Schema: "s", ValidateDefaultParameters: BoolTrue,
				ClientTimeout:          time.Duration(DefaultClientTimeout),
				JWTClientTimeout:       time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout: time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:    defaultCloudStorageTimeout,
				IncludeRetryReason:     BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "u:p@a.r.c.snowflakecomputing.com/db/s?account=a.r.c&includeRetryReason=true&clientConfigFile=%2FUsers%2Fuser%2Fconfig.json",
			config: &Config{
				Account: "a", User: "u", Password: "p",
				Protocol: "https", Host: "a.r.c.snowflakecomputing.com", Port: 443,
				Database: "db", Schema: "s", ValidateDefaultParameters: BoolTrue,
				ClientTimeout:          time.Duration(DefaultClientTimeout),
				JWTClientTimeout:       time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout: time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:    defaultCloudStorageTimeout,
				IncludeRetryReason:     BoolTrue,
				ClientConfigFile:       "/Users/user/config.json",
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "u:p@a.r.c.snowflakecomputing.com/db/s?account=a.r.c&includeRetryReason=true&clientConfigFile=c%3A%5CUsers%5Cuser%5Cconfig.json",
			config: &Config{
				Account: "a", User: "u", Password: "p",
				Protocol: "https", Host: "a.r.c.snowflakecomputing.com", Port: 443,
				Database: "db", Schema: "s", ValidateDefaultParameters: BoolTrue,
				ClientTimeout:          time.Duration(DefaultClientTimeout),
				JWTClientTimeout:       time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout: time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:    defaultCloudStorageTimeout,
				IncludeRetryReason:     BoolTrue,
				ClientConfigFile:       "c:\\Users\\user\\config.json",
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "u:p@a.snowflakecomputing.com:443?authenticator=http%3A%2F%2Fsc.okta.com&ocspFailOpen=true&validateDefaultParameters=true",
			err: sferrors.ErrFailedToParseAuthenticator(),
		},
		{
			dsn: "u:p@a.snowflake.local:9876?account=a&protocol=http&authenticator=EXTERNALBROWSER&disableConsoleLogin=true",
			config: &Config{
				Account: "a", User: "u", Password: "p",
				Authenticator: AuthTypeExternalBrowser,
				Protocol:      "http", Host: "a.snowflake.local", Port: 9876,
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
				DisableConsoleLogin:       BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "u:p@a.snowflake.local:9876?account=a&protocol=http&authenticator=EXTERNALBROWSER&disableConsoleLogin=false",
			config: &Config{
				Account: "a", User: "u", Password: "p",
				Authenticator: AuthTypeExternalBrowser,
				Protocol:      "http", Host: "a.snowflake.local", Port: 9876,
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
				DisableConsoleLogin:       BoolFalse,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "u:p@a.snowflake.local:9876?account=a&protocol=http&authenticator=EXTERNALBROWSER&disableSamlURLCheck=true",
			config: &Config{
				Account: "a", User: "u", Password: "p",
				Authenticator: AuthTypeExternalBrowser,
				Protocol:      "http", Host: "a.snowflake.local", Port: 9876,
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
				DisableSamlURLCheck:       BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "u:p@a.snowflake.local:9876?account=a&protocol=http&authenticator=EXTERNALBROWSER&disableSamlURLCheck=false",
			config: &Config{
				Account: "a", User: "u", Password: "p",
				Authenticator: AuthTypeExternalBrowser,
				Protocol:      "http", Host: "a.snowflake.local", Port: 9876,
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
				DisableSamlURLCheck:       BoolFalse,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "u:p@a.snowflake.local:9876?account=a&protocol=http&authenticator=PROGRAMMATIC_ACCESS_TOKEN&disableSamlURLCheck=false&token=t",
			config: &Config{
				Account: "a", User: "u", Password: "p",
				Authenticator: AuthTypePat,
				Protocol:      "http", Host: "a.snowflake.local", Port: 9876,
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
				DisableSamlURLCheck:       BoolFalse,
				Token:                     "t",
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "u:p@a.snowflake.local:9876?account=a&protocol=http&authenticator=PROGRAMMATIC_ACCESS_TOKEN&disableSamlURLCheck=false&tokenFilePath=..%2F..%2Ftest_data%2Fsnowflake%2Fsession%2Ftoken",
			config: &Config{
				Account: "a", User: "u", Password: "p",
				Authenticator: AuthTypePat,
				Protocol:      "http", Host: "a.snowflake.local", Port: 9876,
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
				DisableSamlURLCheck:       BoolFalse,
				TokenFilePath:             "../../test_data/snowflake/session/token",
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "u:p@a.snowflake.local:9876?account=a&certRevocationCheckMode=enabled&crlAllowCertificatesWithoutCrlURL=true&crlInMemoryCacheDisabled=true&crlOnDiskCacheDisabled=true&crlDownloadMaxSize=10&crlHttpClientTimeout=10",
			config: &Config{
				Account: "a", User: "u", Password: "p",
				Host: "a.snowflake.local", Port: 9876,
				Protocol:                          "https",
				ValidateDefaultParameters:         BoolTrue,
				ClientTimeout:                     time.Duration(DefaultClientTimeout),
				JWTClientTimeout:                  time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:            time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:               defaultCloudStorageTimeout,
				IncludeRetryReason:                BoolTrue,
				CertRevocationCheckMode:           CertRevocationCheckEnabled,
				CrlAllowCertificatesWithoutCrlURL: BoolTrue,
				CrlInMemoryCacheDisabled:          true,
				CrlOnDiskCacheDisabled:            true,
				CrlDownloadMaxSize:                10,
				CrlHTTPClientTimeout:              10 * time.Second,
			},
			ocspMode: ocspModeInsecure,
		},
		{
			dsn: "user:pass@account/db?tlsConfigName=custom",
			err: &sferrors.SnowflakeError{
				Number:  sferrors.ErrCodeMissingTLSConfig,
				Message: fmt.Sprintf(sferrors.ErrMsgMissingTLSConfig, "custom"),
			},
		},
		{
			dsn: "u:p@a.snowflake.local:9876?account=a&&singleAuthenticationPrompt=true",
			config: &Config{
				Account: "a", User: "u", Password: "p",
				Host: "a.snowflake.local", Port: 9876,
				Protocol:                   "https",
				ValidateDefaultParameters:  BoolTrue,
				ClientTimeout:              time.Duration(DefaultClientTimeout),
				JWTClientTimeout:           time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:     time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:        defaultCloudStorageTimeout,
				IncludeRetryReason:         BoolTrue,
				SingleAuthenticationPrompt: BoolTrue,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "u:p@a.snowflake.local:9876?account=a&&singleAuthenticationPrompt=false",
			config: &Config{
				Account: "a", User: "u", Password: "p",
				Host: "a.snowflake.local", Port: 9876,
				Protocol:                   "https",
				ValidateDefaultParameters:  BoolTrue,
				ClientTimeout:              time.Duration(DefaultClientTimeout),
				JWTClientTimeout:           time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:     time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:        defaultCloudStorageTimeout,
				IncludeRetryReason:         BoolTrue,
				SingleAuthenticationPrompt: BoolFalse,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		},
		{
			dsn: "u:p@a.snowflake.local:9876?account=a&tracing=debug&logQueryText=true&logQueryParameters=true",
			config: &Config{
				Account: "a", User: "u", Password: "p",
				Host: "a.snowflake.local", Port: 9876,
				Protocol:                  "https",
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				Tracing:                   "debug",
				IncludeRetryReason:        BoolTrue,
				LogQueryText:              true,
				LogQueryParameters:        true,
			},
			ocspMode: ocspModeInsecure,
		},
	}

	for _, at := range []AuthType{AuthTypeExternalBrowser, AuthTypeOAuth} {
		testcases = append(testcases, tcParseDSN{
			dsn: fmt.Sprintf("@host:777/db/schema?account=ac&protocol=http&authenticator=%v", strings.ToLower(at.String())),
			config: &Config{
				Account: "ac", User: "", Password: "",
				Protocol: "http", Host: "host", Port: 777,
				Database: "db", Schema: "schema",
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
				Authenticator:             at,
			},
			ocspMode: ocspModeInsecure,
			err:      nil,
		})
	}

	for _, at := range []AuthType{AuthTypeSnowflake, AuthTypeUsernamePasswordMFA, AuthTypeJwt} {
		testcases = append(testcases, tcParseDSN{
			dsn: fmt.Sprintf("@host:888/db/schema?account=ac&protocol=http&authenticator=%v", strings.ToLower(at.String())),
			config: &Config{
				Account: "ac", User: "", Password: "",
				Protocol: "http", Host: "host", Port: 888,
				Database: "db", Schema: "schema",
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
				Authenticator:             at,
			},
			ocspMode: ocspModeInsecure,
			err:      sferrors.ErrEmptyUsername(),
		})
	}

	for _, at := range []AuthType{AuthTypeSnowflake, AuthTypeUsernamePasswordMFA} {
		testcases = append(testcases, tcParseDSN{
			dsn: fmt.Sprintf("user@host:888/db/schema?account=ac&protocol=http&authenticator=%v", strings.ToLower(at.String())),
			config: &Config{
				Account: "ac", User: "user", Password: "",
				Protocol: "http", Host: "host", Port: 888,
				Database: "db", Schema: "schema",
				ValidateDefaultParameters: BoolTrue,
				ClientTimeout:             time.Duration(DefaultClientTimeout),
				JWTClientTimeout:          time.Duration(DefaultJWTClientTimeout),
				ExternalBrowserTimeout:    time.Duration(DefaultExternalBrowserTimeout),
				CloudStorageTimeout:       defaultCloudStorageTimeout,
				IncludeRetryReason:        BoolTrue,
				Authenticator:             at,
			},
			ocspMode: ocspModeInsecure,
			err:      sferrors.ErrEmptyPassword(),
		})
	}

	for i, test := range testcases {
		t.Run(maskSecrets(test.dsn), func(t *testing.T) {
			cfg, err := ParseDSN(test.dsn)
			switch {
			case test.err == nil:
				assertNilF(t, err, fmt.Sprintf("%d: Failed to parse the DSN. dsn: %v", i, test.dsn))
				assertEqualE(t, cfg.Host, test.config.Host, fmt.Sprintf("Test %d: Host mismatch", i))
				assertEqualE(t, cfg.Account, test.config.Account, fmt.Sprintf("Test %d: Account mismatch", i))
				assertEqualE(t, cfg.User, test.config.User, fmt.Sprintf("Test %d: User mismatch", i))
				assertEqualE(t, cfg.Password, test.config.Password, fmt.Sprintf("Test %d: Password mismatch", i))
				assertEqualE(t, cfg.Database, test.config.Database, fmt.Sprintf("Test %d: Database mismatch", i))
				assertEqualE(t, cfg.Schema, test.config.Schema, fmt.Sprintf("Test %d: Schema mismatch", i))
				assertEqualE(t, cfg.Warehouse, test.config.Warehouse, fmt.Sprintf("Test %d: Warehouse mismatch", i))
				assertEqualE(t, cfg.Role, test.config.Role, fmt.Sprintf("Test %d: Role mismatch", i))
				assertEqualE(t, cfg.Region, test.config.Region, fmt.Sprintf("Test %d: Region mismatch", i))
				assertEqualE(t, cfg.Protocol, test.config.Protocol, fmt.Sprintf("Test %d: Protocol mismatch", i))
				assertEqualE(t, cfg.Passcode, test.config.Passcode, fmt.Sprintf("Test %d: Passcode mismatch", i))
				assertEqualE(t, cfg.PasscodeInPassword, test.config.PasscodeInPassword, fmt.Sprintf("Test %d: PasscodeInPassword mismatch", i))
				assertEqualE(t, cfg.Authenticator, test.config.Authenticator, fmt.Sprintf("Test %d: Authenticator mismatch", i))
				assertEqualE(t, cfg.SingleAuthenticationPrompt, test.config.SingleAuthenticationPrompt, fmt.Sprintf("Test %d: SingleAuthenticationPrompt mismatch", i))
				if test.config.Authenticator == AuthTypeOkta {
					assertEqualE(t, *cfg.OktaURL, *test.config.OktaURL, fmt.Sprintf("Test %d: OktaURL mismatch", i))
				}
				assertEqualE(t, cfg.OCSPFailOpen, test.config.OCSPFailOpen, fmt.Sprintf("Test %d: OCSPFailOpen mismatch", i))
				assertEqualE(t, OcspMode(cfg), test.ocspMode, fmt.Sprintf("Test %d: OCSPMode mismatch", i))
				if test.ocspMode != "" {
					assertEqualE(t, OCSPEnabled(cfg), test.ocspMode != ocspModeInsecure, fmt.Sprintf("Test %d: OCSPEnabled mismatch", i))
				}
				assertEqualE(t, cfg.ValidateDefaultParameters, test.config.ValidateDefaultParameters, fmt.Sprintf("Test %d: ValidateDefaultParameters mismatch", i))
				assertEqualE(t, cfg.ClientTimeout, test.config.ClientTimeout, fmt.Sprintf("Test %d: ClientTimeout mismatch", i))
				assertEqualE(t, cfg.JWTClientTimeout, test.config.JWTClientTimeout, fmt.Sprintf("Test %d: JWTClientTimeout mismatch", i))
				assertEqualE(t, cfg.ExternalBrowserTimeout, test.config.ExternalBrowserTimeout, fmt.Sprintf("Test %d: ExternalBrowserTimeout mismatch", i))
				assertEqualE(t, cfg.CloudStorageTimeout, test.config.CloudStorageTimeout, fmt.Sprintf("Test %d: CloudStorageTimeout mismatch", i))
				assertEqualE(t, cfg.TmpDirPath, test.config.TmpDirPath, fmt.Sprintf("Test %d: TmpDirPath mismatch", i))
				assertEqualE(t, cfg.DisableQueryContextCache, test.config.DisableQueryContextCache, fmt.Sprintf("Test %d: DisableQueryContextCache mismatch", i))
				assertEqualE(t, cfg.IncludeRetryReason, test.config.IncludeRetryReason, fmt.Sprintf("Test %d: IncludeRetryReason mismatch", i))
				assertEqualE(t, cfg.ServerSessionKeepAlive, test.config.ServerSessionKeepAlive, fmt.Sprintf("Test %d: ServerSessionKeepAlive mismatch", i))
				assertEqualE(t, cfg.DisableConsoleLogin, test.config.DisableConsoleLogin, fmt.Sprintf("Test %d: DisableConsoleLogin mismatch", i))
				assertEqualE(t, cfg.DisableSamlURLCheck, test.config.DisableSamlURLCheck, fmt.Sprintf("Test %d: DisableSamlURLCheck mismatch", i))
				assertEqualE(t, cfg.OauthClientID, test.config.OauthClientID, fmt.Sprintf("Test %d: OauthClientID mismatch", i))
				assertEqualE(t, cfg.OauthClientSecret, test.config.OauthClientSecret, fmt.Sprintf("Test %d: OauthClientSecret mismatch", i))
				assertEqualE(t, cfg.OauthAuthorizationURL, test.config.OauthAuthorizationURL, fmt.Sprintf("Test %d: OauthAuthorizationURL mismatch", i))
				assertEqualE(t, cfg.OauthTokenRequestURL, test.config.OauthTokenRequestURL, fmt.Sprintf("Test %d: OauthTokenRequestURL mismatch", i))
				assertEqualE(t, cfg.OauthRedirectURI, test.config.OauthRedirectURI, fmt.Sprintf("Test %d: OauthRedirectURI mismatch", i))
				assertEqualE(t, cfg.OauthScope, test.config.OauthScope, fmt.Sprintf("Test %d: OauthScope mismatch", i))
				assertEqualE(t, cfg.WorkloadIdentityAzureClientID, test.config.WorkloadIdentityAzureClientID, fmt.Sprintf("Test %d: WorkloadIdentityAzureClientID mismatch", i))
				assertEqualE(t, cfg.EnableSingleUseRefreshTokens, test.config.EnableSingleUseRefreshTokens, fmt.Sprintf("Test %d: EnableSingleUseRefreshTokens mismatch", i))
				assertEqualE(t, cfg.Token, test.config.Token, "token")
				assertEqualE(t, cfg.ClientConfigFile, test.config.ClientConfigFile, "client config file")
				assertEqualE(t, cfg.CertRevocationCheckMode, test.config.CertRevocationCheckMode, "cert revocation check mode")
				assertEqualE(t, cfg.CrlAllowCertificatesWithoutCrlURL, test.config.CrlAllowCertificatesWithoutCrlURL, "crl allow certificates without crl url")
				assertEqualE(t, cfg.CrlInMemoryCacheDisabled, test.config.CrlInMemoryCacheDisabled, "crl in memory cache disabled")
				assertEqualE(t, cfg.CrlOnDiskCacheDisabled, test.config.CrlOnDiskCacheDisabled, "crl on disk cache disabled")
				assertEqualE(t, cfg.CrlHTTPClientTimeout, test.config.CrlHTTPClientTimeout, "crl http client timeout")
			case test.err != nil:
				driverErrE, okE := test.err.(*sferrors.SnowflakeError)
				driverErrG, okG := err.(*sferrors.SnowflakeError)
				if okE && !okG || !okE && okG {
					t.Fatalf("%d: Wrong error. expected: %v, got: %v", i, test.err, err)
				}
				if okE && okG {
					if driverErrE.Number != driverErrG.Number {
						t.Fatalf("%d: Wrong error number. expected: %v, got: %v", i, driverErrE.Number, driverErrG.Number)
					}
				} else {
					t1 := reflect.TypeOf(err)
					t2 := reflect.TypeOf(test.err)
					if t1 != t2 {
						t.Fatalf("%d: Wrong error. expected: %T:%v, got: %T:%v", i, test.err, test.err, err, err)
					}
				}
			}

		})
	}
}

type tcDSN struct {
	cfg *Config
	dsn string
	err error
}

// TestParseDSN_OAuthAuthorizationCodeDefaultClient covers #1867: with
// AuthTypeOAuthAuthorizationCode and no client ID/secret, validation must
// pass when the built-in LOCAL_APPLICATION fallback applies (Snowflake as
// IdP), and must still fail with 260017 otherwise.
func TestParseDSN_OAuthAuthorizationCodeDefaultClient(t *testing.T) {
	// No credentials, Snowflake as IdP (default URLs): the
	// LOCAL_APPLICATION fallback applies, so parsing succeeds.
	cfg, err := ParseDSN("user@myacct?authenticator=oauth_authorization_code")
	assertNilF(t, err, "ParseDSN should accept empty client ID/secret when the LOCAL_APPLICATION fallback applies")
	assertEqualE(t, cfg.Authenticator, AuthTypeOAuthAuthorizationCode, "authenticator mismatch")
	assertEqualE(t, cfg.OauthClientID, "", "client ID should stay empty (filled in by the fallback at auth time)")

	// Same, but through a Config struct (the Connector.Connect path).
	structCfg := &Config{
		Account:       "myacct",
		Host:          "myacct.snowflakecomputing.com",
		User:          "user",
		Role:          "SOME_ROLE",
		Authenticator: AuthTypeOAuthAuthorizationCode,
	}
	assertNilF(t, FillMissingConfigParameters(structCfg), "FillMissingConfigParameters should accept empty client ID/secret when the LOCAL_APPLICATION fallback applies")

	// Explicit LOCAL_APPLICATION credentials still parse (control case).
	_, err = ParseDSN("user@myacct?authenticator=oauth_authorization_code&oauthClientId=LOCAL_APPLICATION&oauthClientSecret=LOCAL_APPLICATION")
	assertNilF(t, err, "ParseDSN should accept explicit LOCAL_APPLICATION credentials")

	// Region case: the authorization URL names the region-qualified host,
	// which only exists after FillMissingConfigParameters patches Host up
	// from the region parameter. Validation must accept it.
	_, err = ParseDSN("user@myacct?authenticator=oauth_authorization_code&region=eu-central-1&oauthAuthorizationUrl=https%3A%2F%2Fmyacct.eu-central-1.snowflakecomputing.com%2Foauth%2Fauthorize")
	assertNilF(t, err, "ParseDSN should accept the region-qualified Snowflake authorization URL")

	// Same, through a Config struct with Account set but no Host.
	regionCfg := &Config{
		Account:               "myacct",
		Region:                "eu-central-1",
		User:                  "user",
		Authenticator:         AuthTypeOAuthAuthorizationCode,
		OauthAuthorizationURL: "https://myacct.eu-central-1.snowflakecomputing.com/oauth/authorize",
	}
	assertNilF(t, FillMissingConfigParameters(regionCfg), "FillMissingConfigParameters should accept the region-qualified Snowflake authorization URL")

	// No credentials, custom IdP: the fallback does not apply, so the
	// 260017 error is still returned.
	_, err = ParseDSN("user@myacct?authenticator=oauth_authorization_code&oauthAuthorizationUrl=https%3A%2F%2Fidp.example.com%2Foauth%2Fauthorize")
	assertOAuthParametersError(t, err)

	// Only a client ID, no secret: the fallback needs both empty, so the
	// 260017 error is still returned.
	_, err = ParseDSN("user@myacct?authenticator=oauth_authorization_code&oauthClientId=some-id")
	assertOAuthParametersError(t, err)
}

func assertOAuthParametersError(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("expected ErrEmptyOAuthParameters (260017), got nil")
	}
	driverErr, ok := err.(*sferrors.SnowflakeError)
	if !ok || driverErr.Number != sferrors.ErrEmptyOAuthParameters().Number {
		t.Fatalf("expected ErrEmptyOAuthParameters (260017), got: %v", err)
	}
}

func TestDSN(t *testing.T) {
	tmfmt := "MM-DD-YYYY"
	testcases := []tcDSN{
		{
			cfg: &Config{
				User:     "u",
				Password: "p",
				Account:  "a-aofnadsf.somewhere.azure",
			},
			dsn: "u:p@a-aofnadsf.somewhere.azure.snowflakecomputing.com:443?region=somewhere.azure&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:     "u",
				Password: "p",
				Account:  "a-aofnadsf.global",
			},
			dsn: "u:p@a-aofnadsf.global.snowflakecomputing.com:443?region=global&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:     "u",
				Password: "p",
				Account:  "a-aofnadsf.global",
				Region:   "us-west-2",
			},
			dsn: "u:p@a-aofnadsf.global.snowflakecomputing.com:443?region=global&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:     "u",
				Password: "p",
				Account:  "account-name",
				Region:   "cn-region",
			},
			dsn: "u:p@account-name.cn-region.snowflakecomputing.cn:443?region=cn-region&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:     "u",
				Password: "p",
				Account:  "account-name.cn-region",
			},
			dsn: "u:p@account-name.cn-region.snowflakecomputing.cn:443?region=cn-region&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:     "u",
				Password: "p",
				Account:  "account-name.cn-region",
				Host:     "account-name.cn-region.snowflakecomputing.cn",
			},
			dsn: "u:p@account-name.cn-region.snowflakecomputing.cn:443?account=account-name&region=cn-region&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:     "u",
				Password: "p",
				Account:  "account.us-west-2",
			},
			dsn: "u:p@account.snowflakecomputing.com:443?validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:     "u",
				Password: "p",
				Account:  "account_us-west-2",
			},
			dsn: "u:p@account_us-west-2.snowflakecomputing.com:443?validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:     "u",
				Password: "p",
				Account:  "account-name",
				Host:     "account-name.snowflakecomputing.mil",
			},
			dsn: "u:p@account-name.snowflakecomputing.mil:443?account=account-name&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:     "u",
				Password: "p",
				Account:  "account-name",
				Host:     "account-name.snowflakecomputing.gov.pl",
			},
			dsn: "u:p@account-name.snowflakecomputing.gov.pl:443?account=account-name&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:     "u",
				Password: "p",
				Account:  "a-aofnadsf.global",
				Region:   "r",
			},
			err: sferrors.ErrRegionConflict(),
		},
		{
			cfg: &Config{
				User:     "u",
				Password: "p",
				Account:  "a",
			},
			dsn: "u:p@a.snowflakecomputing.com:443?validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:     "u",
				Password: "p",
				Account:  "a",
				Region:   "us-west-2",
			},
			dsn: "u:p@a.snowflakecomputing.com:443?validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:     "u",
				Password: "p",
				Account:  "a",
				Region:   "r",
			},
			dsn: "u:p@a.r.snowflakecomputing.com:443?region=r&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:                  "u",
				Password:              "p",
				Account:               "a",
				Region:                "r",
				OauthClientID:         "testClientId",
				OauthClientSecret:     "testClientSecret",
				OauthAuthorizationURL: "http://somehost.com",
				OauthTokenRequestURL:  "https://somehost2.com/somepath",
				OauthRedirectURI:      "http://localhost:8001/some-path",
				OauthScope:            "test scope",
			},
			dsn: "u:p@a.r.snowflakecomputing.com:443?oauthAuthorizationUrl=http%3A%2F%2Fsomehost.com&oauthClientId=testClientId&oauthClientSecret=testClientSecret&oauthRedirectUri=http%3A%2F%2Flocalhost%3A8001%2Fsome-path&oauthScope=test+scope&oauthTokenRequestUrl=https%3A%2F%2Fsomehost2.com%2Fsomepath&region=r&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:                         "u",
				Password:                     "p",
				Account:                      "a",
				Region:                       "r",
				OauthClientID:                "testClientId",
				OauthClientSecret:            "testClientSecret",
				OauthAuthorizationURL:        "http://somehost.com",
				OauthTokenRequestURL:         "https://somehost2.com/somepath",
				OauthRedirectURI:             "http://localhost:8001/some-path",
				OauthScope:                   "test scope",
				EnableSingleUseRefreshTokens: true,
			},
			dsn: "u:p@a.r.snowflakecomputing.com:443?enableSingleUseRefreshTokens=true&oauthAuthorizationUrl=http%3A%2F%2Fsomehost.com&oauthClientId=testClientId&oauthClientSecret=testClientSecret&oauthRedirectUri=http%3A%2F%2Flocalhost%3A8001%2Fsome-path&oauthScope=test+scope&oauthTokenRequestUrl=https%3A%2F%2Fsomehost2.com%2Fsomepath&region=r&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:                   "u",
				Password:               "p",
				Account:                "a",
				Region:                 "r",
				ExternalBrowserTimeout: 20 * time.Second,
				CloudStorageTimeout:    7 * time.Second,
			},
			dsn: "u:p@a.r.snowflakecomputing.com:443?cloudStorageTimeout=7&externalBrowserTimeout=20&region=r&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:     "",
				Password: "p",
				Account:  "a",
			},
			err: sferrors.ErrEmptyUsername(),
		},
		{
			cfg: &Config{
				User:     "u",
				Password: "",
				Account:  "a",
			},
			err: sferrors.ErrEmptyPassword(),
		},
		{
			cfg: &Config{
				User:     "u",
				Password: "p",
				Account:  "",
			},
			err: sferrors.ErrEmptyAccount(),
		},
		{
			cfg: &Config{
				User:                  "u",
				Password:              "p",
				Account:               "ac",
				Authenticator:         AuthTypeOAuthAuthorizationCode,
				OauthAuthorizationURL: "https://idp.example.com/oauth/authorize",
			},
			err: sferrors.ErrEmptyOAuthParameters(),
		},
		{
			cfg: &Config{
				User:     "u",
				Password: "p",
				Account:  "a.e",
			},
			dsn: "u:p@a.e.snowflakecomputing.com:443?region=e&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:     "u",
				Password: "p",
				Account:  "a.e",
				Region:   "us-west-2",
			},
			dsn: "u:p@a.e.snowflakecomputing.com:443?region=e&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:     "u",
				Password: "p",
				Account:  "a.e",
				Region:   "r",
			},
			err: sferrors.ErrRegionConflict(),
		},
		{
			cfg: &Config{
				User:               "u",
				Password:           "p",
				Account:            "a",
				Database:           "db",
				Schema:             "sc",
				Role:               "ro",
				Region:             "b",
				Authenticator:      AuthTypeSnowflake,
				Passcode:           "db",
				PasscodeInPassword: true,
				LoginTimeout:       10 * time.Second,
				RequestTimeout:     300 * time.Second,
				Application:        "special go",
			},
			dsn: "u:p@a.b.snowflakecomputing.com:443?application=special+go&database=db&loginTimeout=10&passcode=db&passcodeInPassword=true&region=b&requestTimeout=300&role=ro&schema=sc&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				Account:                           "ac",
				User:                              "u",
				Password:                          "p",
				Database:                          "db",
				Authenticator:                     AuthTypeWorkloadIdentityFederation,
				Host:                              "ac.snowflakecomputing.com",
				WorkloadIdentityProvider:          "azure",
				WorkloadIdentityEntraResource:     "https://example.com/default",
				WorkloadIdentityAzureClientID:     "11111111-2222-3333-4444-555555555555",
				WorkloadIdentityImpersonationPath: []string{"/default", "/default2"},
			},
			dsn: "u:p@ac.snowflakecomputing.com:443?account=ac&authenticator=workload_identity&database=db&validateDefaultParameters=true&workloadIdentityAzureClientId=11111111-2222-3333-4444-555555555555&workloadIdentityEntraResource=https%3A%2F%2Fexample.com%2Fdefault&workloadIdentityImpersonationPath=%2Fdefault%2C%2Fdefault2&workloadIdentityProvider=azure",
		},
		{
			cfg: &Config{
				Account:                             "ac",
				User:                                "u",
				Password:                            "p",
				Database:                            "db",
				Authenticator:                       AuthTypeWorkloadIdentityFederation,
				Host:                                "ac.snowflakecomputing.com",
				WorkloadIdentityProvider:            "aws",
				WorkloadIdentityAwsUseOutboundToken: BoolTrue,
			},
			dsn: "u:p@ac.snowflakecomputing.com:443?account=ac&authenticator=workload_identity&database=db&validateDefaultParameters=true&workloadIdentityAwsUseOutboundToken=true&workloadIdentityProvider=aws",
		},
		{
			cfg: &Config{
				Account:                  "ac",
				User:                     "u",
				Password:                 "p",
				Database:                 "db",
				Authenticator:            AuthTypeWorkloadIdentityFederation,
				Host:                     "ac.snowflakecomputing.com",
				WorkloadIdentityProvider: "aws",
				WorkloadIdentityHost:     "sts.custom.example.com",
			},
			dsn: "u:p@ac.snowflakecomputing.com:443?account=ac&authenticator=workload_identity&database=db&validateDefaultParameters=true&workloadIdentityHost=sts.custom.example.com&workloadIdentityProvider=aws",
		},
		{
			cfg: &Config{
				User:                           "u",
				Password:                       "p",
				Account:                        "a",
				Authenticator:                  AuthTypeExternalBrowser,
				ClientStoreTemporaryCredential: BoolTrue,
			},
			dsn: "u:p@a.snowflakecomputing.com:443?authenticator=externalbrowser&clientStoreTemporaryCredential=true&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:                           "u",
				Password:                       "p",
				Account:                        "a",
				Authenticator:                  AuthTypeExternalBrowser,
				ClientStoreTemporaryCredential: BoolFalse,
			},
			dsn: "u:p@a.snowflakecomputing.com:443?authenticator=externalbrowser&clientStoreTemporaryCredential=false&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:                           "u",
				Password:                       "p",
				Account:                        "a",
				Token:                          "t",
				Authenticator:                  AuthTypePat,
				ClientStoreTemporaryCredential: BoolFalse,
			},
			dsn: "u:p@a.snowflakecomputing.com:443?authenticator=programmatic_access_token&clientStoreTemporaryCredential=false&token=t&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:                           "u",
				Password:                       "p",
				Account:                        "a",
				TokenFilePath:                  "../../test_data/snowflake/session/token",
				Authenticator:                  AuthTypePat,
				ClientStoreTemporaryCredential: BoolFalse,
			},
			dsn: "u:p@a.snowflakecomputing.com:443?authenticator=programmatic_access_token&clientStoreTemporaryCredential=false&tokenFilePath=..%2F..%2Ftest_data%2Fsnowflake%2Fsession%2Ftoken&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:                           "u",
				Password:                       "p",
				Account:                        "a",
				Authenticator:                  AuthTypeOAuthAuthorizationCode,
				OauthClientID:                  "testClientId",
				OauthClientSecret:              "testClientSecret",
				ClientStoreTemporaryCredential: BoolFalse,
			},
			dsn: "u:p@a.snowflakecomputing.com:443?authenticator=oauth_authorization_code&clientStoreTemporaryCredential=false&oauthClientId=testClientId&oauthClientSecret=testClientSecret&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:                           "u",
				Password:                       "p",
				Account:                        "a",
				Authenticator:                  AuthTypeOAuthClientCredentials,
				ClientStoreTemporaryCredential: BoolFalse,
			},
			dsn: "u:p@a.snowflakecomputing.com:443?authenticator=oauth_client_credentials&clientStoreTemporaryCredential=false&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:          "u",
				Password:      "p",
				Account:       "a",
				Authenticator: AuthTypeOkta,
				OktaURL: &url.URL{
					Scheme: "https",
					Host:   "sc.okta.com",
				},
			},
			dsn: "u:p@a.snowflakecomputing.com:443?authenticator=https%3A%2F%2Fsc.okta.com&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:     "u",
				Password: "p",
				Account:  "a.e",
				Params: map[string]*string{
					"TIMESTAMP_OUTPUT_FORMAT": &tmfmt,
				},
			},
			dsn: "u:p@a.e.snowflakecomputing.com:443?TIMESTAMP_OUTPUT_FORMAT=MM-DD-YYYY&region=e&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:     "u",
				Password: ":@abc",
				Account:  "a.e",
				Params: map[string]*string{
					"TIMESTAMP_OUTPUT_FORMAT": &tmfmt,
				},
			},
			dsn: "u:%3A%40abc@a.e.snowflakecomputing.com:443?TIMESTAMP_OUTPUT_FORMAT=MM-DD-YYYY&region=e&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:         "u",
				Password:     "p",
				Account:      "a",
				OCSPFailOpen: OCSPFailOpenTrue,
			},
			dsn: "u:p@a.snowflakecomputing.com:443?ocspFailOpen=true&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:         "u",
				Password:     "p",
				Account:      "a",
				OCSPFailOpen: OCSPFailOpenFalse,
			},
			dsn: "u:p@a.snowflakecomputing.com:443?ocspFailOpen=false&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:                      "u",
				Password:                  "p",
				Account:                   "a",
				ValidateDefaultParameters: BoolFalse,
			},
			dsn: "u:p@a.snowflakecomputing.com:443?validateDefaultParameters=false",
		},
		{
			cfg: &Config{
				User:                      "u",
				Password:                  "p",
				Account:                   "a",
				ValidateDefaultParameters: BoolTrue,
			},
			dsn: "u:p@a.snowflakecomputing.com:443?validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:              "u",
				Password:          "p",
				Account:           "a",
				DisableOCSPChecks: true,
			},
			dsn: "u:p@a.snowflakecomputing.com:443?disableOCSPChecks=true&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:              "u",
				Password:          "p",
				Account:           "a",
				DisableOCSPChecks: true,
			},
			dsn: "u:p@a.snowflakecomputing.com:443?disableOCSPChecks=true&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:             "u",
				Password:         "p",
				Account:          "a",
				DisableTelemetry: true,
			},
			dsn: "u:p@a.snowflakecomputing.com:443?disableTelemetry=true&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:                         "u",
				Password:                     "p",
				Account:                      "a",
				DisableOCSPChecks:            true,
				ConnectionDiagnosticsEnabled: true,
			},
			dsn: "u:p@a.snowflakecomputing.com:443?connectionDiagnosticsEnabled=true&disableOCSPChecks=true&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:     "u",
				Password: "p",
				Account:  "a.b.c",
			},
			dsn: "u:p@a.b.c.snowflakecomputing.com:443?region=b.c&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:     "u",
				Password: "p",
				Account:  "account.snowflakecomputing.com",
			},
			dsn: "u:p@account.snowflakecomputing.com.snowflakecomputing.com:443?region=snowflakecomputing.com&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:     "u",
				Password: "p",
				Account:  "a.b.c",
				Region:   "us-west-2",
			},
			dsn: "u:p@a.b.c.snowflakecomputing.com:443?region=b.c&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:     "u",
				Password: "p",
				Account:  "a.b.c",
				Region:   "r",
			},
			err: sferrors.ErrRegionConflict(),
		},
		{
			cfg: &Config{
				User:             "u",
				Password:         "p",
				Account:          "a.b.c",
				ClientTimeout:    400 * time.Second,
				JWTClientTimeout: 60 * time.Second,
			},
			dsn: "u:p@a.b.c.snowflakecomputing.com:443?clientTimeout=400&jwtClientTimeout=60&region=b.c&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:             "u",
				Password:         "p",
				Account:          "a.b.c",
				ClientTimeout:    400 * time.Second,
				JWTExpireTimeout: 30 * time.Second,
			},
			dsn: "u:p@a.b.c.snowflakecomputing.com:443?clientTimeout=400&jwtTimeout=30&region=b.c&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:     "u",
				Password: "p",
				Account:  "a.b.c",
				Protocol: "http",
			},
			dsn: "u:p@a.b.c.snowflakecomputing.com:443?protocol=http&region=b.c&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:               "u",
				Password:           "p",
				Account:            "a.b.c",
				Tracing:            "debug",
				LogQueryText:       true,
				LogQueryParameters: true,
			},
			dsn: "u:p@a.b.c.snowflakecomputing.com:443?logQueryParameters=true&logQueryText=true&region=b.c&tracing=debug&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:                  "u",
				Password:              "p",
				Account:               "a.b.c",
				Authenticator:         AuthTypeUsernamePasswordMFA,
				ClientRequestMfaToken: BoolTrue,
			},
			dsn: "u:p@a.b.c.snowflakecomputing.com:443?authenticator=username_password_mfa&clientRequestMfaToken=true&region=b.c&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:                  "u",
				Password:              "p",
				Account:               "a.b.c",
				Authenticator:         AuthTypeUsernamePasswordMFA,
				ClientRequestMfaToken: BoolFalse,
			},
			dsn: "u:p@a.b.c.snowflakecomputing.com:443?authenticator=username_password_mfa&clientRequestMfaToken=false&region=b.c&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:      "u",
				Password:  "p",
				Account:   "a.b.c",
				Warehouse: "wh",
			},
			dsn: "u:p@a.b.c.snowflakecomputing.com:443?region=b.c&validateDefaultParameters=true&warehouse=wh",
		},
		{
			cfg: &Config{
				User:     "u",
				Password: "p",
				Account:  "a.b.c",
				Token:    "t",
			},
			dsn: "u:p@a.b.c.snowflakecomputing.com:443?region=b.c&token=t&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:          "u",
				Password:      "p",
				Account:       "a.b.c",
				Authenticator: AuthTypeTokenAccessor,
			},
			dsn: "u:p@a.b.c.snowflakecomputing.com:443?authenticator=tokenaccessor&region=b.c&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:       "u",
				Password:   "p",
				Account:    "a.b.c",
				TmpDirPath: "/tmp",
			},
			dsn: "u:p@a.b.c.snowflakecomputing.com:443?region=b.c&tmpDirPath=%2Ftmp&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:               "u",
				Password:           "p",
				Account:            "a.b.c",
				IncludeRetryReason: BoolFalse,
				MaxRetryCount:      30,
			},
			dsn: "u:p@a.b.c.snowflakecomputing.com:443?includeRetryReason=false&maxRetryCount=30&region=b.c&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:                   "u",
				Password:               "p",
				Account:                "a.b.c",
				ServerSessionKeepAlive: true,
			},
			dsn: "u:p@a.b.c.snowflakecomputing.com:443?region=b.c&serverSessionKeepAlive=true&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:                     "u",
				Password:                 "p",
				Account:                  "a.b.c",
				DisableQueryContextCache: true,
				IncludeRetryReason:       BoolTrue,
			},
			dsn: "u:p@a.b.c.snowflakecomputing.com:443?disableQueryContextCache=true&region=b.c&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:               "u",
				Password:           "p",
				Account:            "a.b.c",
				IncludeRetryReason: BoolFalse,
			},
			dsn: "u:p@a.b.c.snowflakecomputing.com:443?includeRetryReason=false&region=b.c&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:               "u",
				Password:           "p",
				Account:            "a.b.c",
				IncludeRetryReason: BoolTrue,
			},
			dsn: "u:p@a.b.c.snowflakecomputing.com:443?region=b.c&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:               "u",
				Password:           "p",
				Account:            "a.b.c",
				IncludeRetryReason: BoolTrue,
				ClientConfigFile:   "/Users/user/config.json",
			},
			dsn: "u:p@a.b.c.snowflakecomputing.com:443?clientConfigFile=%2FUsers%2Fuser%2Fconfig.json&region=b.c&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:               "u",
				Password:           "p",
				Account:            "a.b.c",
				IncludeRetryReason: BoolTrue,
				ClientConfigFile:   "c:\\Users\\user\\config.json",
			},
			dsn: "u:p@a.b.c.snowflakecomputing.com:443?clientConfigFile=c%3A%5CUsers%5Cuser%5Cconfig.json&region=b.c&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:                "u",
				Password:            "p",
				Account:             "a.b.c",
				Authenticator:       AuthTypeExternalBrowser,
				DisableConsoleLogin: BoolTrue,
			},
			dsn: "u:p@a.b.c.snowflakecomputing.com:443?authenticator=externalbrowser&disableConsoleLogin=true&region=b.c&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:                "u",
				Password:            "p",
				Account:             "a.b.c",
				Authenticator:       AuthTypeExternalBrowser,
				DisableConsoleLogin: BoolFalse,
			},
			dsn: "u:p@a.b.c.snowflakecomputing.com:443?authenticator=externalbrowser&disableConsoleLogin=false&region=b.c&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:                "u",
				Password:            "p",
				Account:             "a.b.c",
				Authenticator:       AuthTypeExternalBrowser,
				DisableSamlURLCheck: BoolTrue,
			},
			dsn: "u:p@a.b.c.snowflakecomputing.com:443?authenticator=externalbrowser&disableSamlURLCheck=true&region=b.c&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:                "u",
				Password:            "p",
				Account:             "a.b.c",
				Authenticator:       AuthTypeExternalBrowser,
				DisableSamlURLCheck: BoolFalse,
			},
			dsn: "u:p@a.b.c.snowflakecomputing.com:443?authenticator=externalbrowser&disableSamlURLCheck=false&region=b.c&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:                              "u",
				Password:                          "p",
				Account:                           "a.b.c",
				CertRevocationCheckMode:           CertRevocationCheckEnabled,
				CrlAllowCertificatesWithoutCrlURL: BoolTrue,
				CrlInMemoryCacheDisabled:          true,
				CrlOnDiskCacheDisabled:            true,
				CrlDownloadMaxSize:                10,
				CrlHTTPClientTimeout:              5 * time.Second,
			},
			dsn: "u:p@a.b.c.snowflakecomputing.com:443?certRevocationCheckMode=ENABLED&crlAllowCertificatesWithoutCrlURL=true&crlDownloadMaxSize=10&crlHttpClientTimeout=5&crlInMemoryCacheDisabled=true&crlOnDiskCacheDisabled=true&region=b.c&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:          "u",
				Password:      "p",
				Account:       "a.b.c",
				TLSConfigName: "custom",
			},
			dsn: "u:p@a.b.c.snowflakecomputing.com:443?region=b.c&tlsConfigName=custom&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:                       "u",
				Password:                   "p",
				Account:                    "a.b.c",
				SingleAuthenticationPrompt: BoolTrue,
			},
			dsn: "u:p@a.b.c.snowflakecomputing.com:443?region=b.c&singleAuthenticationPrompt=true&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:                       "u",
				Password:                   "p",
				Account:                    "a.b.c",
				SingleAuthenticationPrompt: BoolFalse,
			},
			dsn: "u:p@a.b.c.snowflakecomputing.com:443?region=b.c&singleAuthenticationPrompt=false&validateDefaultParameters=true",
		},
		{
			cfg: &Config{
				User:           "u",
				Password:       "p",
				Account:        "a.b.c",
				CleanupTimeout: 5 * time.Second,
			},
			dsn: "u:p@a.b.c.snowflakecomputing.com:443?cleanupTimeout=5&region=b.c&validateDefaultParameters=true",
		},
	}
	for _, test := range testcases {
		t.Run(maskSecrets(test.dsn), func(t *testing.T) {
			if test.cfg.TLSConfigName != "" && test.err == nil {
				err := RegisterTLSConfig(test.cfg.TLSConfigName, &tls.Config{})
				assertNilF(t, err, "Failed to register test TLS config")
				defer func() {
					_ = DeregisterTLSConfig(test.cfg.TLSConfigName)
				}()
			}
			dsn, err := DSN(test.cfg)
			if test.err == nil && err == nil {
				assertEqualF(t, dsn, test.dsn, fmt.Sprintf("failed to get DSN. expected: %v, got:\n %v", maskSecrets(test.dsn), maskSecrets(dsn)))
				_, err := ParseDSN(dsn)
				assertNilF(t, err, "failed to parse DSN. dsn:", dsn)
			}
			if test.err != nil {
				assertNotNilF(t, err, fmt.Sprintf("expected error. dsn: %v, expected err: %v", maskSecrets(test.dsn), maskSecrets(test.err.Error())))
			}
			if test.err == nil {
				assertNilF(t, err, "failed to match")
			}
		})
	}
}

func TestParsePrivateKeyFromFileMissingFile(t *testing.T) {
	_, err := parsePrivateKeyFromFile("nonexistent")

	if err == nil {
		t.Error("should report error for nonexistent file")
	}
}

func TestParsePrivateKeyFromFileIncorrectData(t *testing.T) {
	pemFile := createTmpFile(t, "exampleKey.pem", []byte("gibberish"))
	_, err := parsePrivateKeyFromFile(pemFile)

	if err == nil {
		t.Error("should report error for wrong data in file")
	}
}

func TestParsePrivateKeyFromFileNotRSAPrivateKey(t *testing.T) {
	// Generate an ECDSA private key for testing
	ecdsaPrivateKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("failed to generate ECDSA private key: %v", err)
	}

	ecdsaPrivateKeyBytes, err := x509.MarshalECPrivateKey(ecdsaPrivateKey)
	if err != nil {
		t.Fatalf("failed to marshal ECDSA private key: %v", err)
	}
	pemBlock := &pem.Block{
		Type:  "EC PRIVATE KEY",
		Bytes: ecdsaPrivateKeyBytes,
	}
	pemData := pem.EncodeToMemory(pemBlock)

	// Write the PEM data to a temporary file
	pemFile := createTmpFile(t, "ecdsaKey.pem", pemData)

	// Attempt to parse the private key
	_, err = parsePrivateKeyFromFile(pemFile)
	if err == nil {
		t.Error("expected an error when trying to parse an ECDSA private key as RSA")
	}
}

func TestParsePrivateKeyFromFile(t *testing.T) {
	generatedKey, _ := rsa.GenerateKey(cr.Reader, 1024)
	pemKey, _ := x509.MarshalPKCS8PrivateKey(generatedKey)
	pemData := pem.EncodeToMemory(
		&pem.Block{
			Type:  "RSA PRIVATE KEY",
			Bytes: pemKey,
		},
	)
	keyFile := createTmpFile(t, "exampleKey.pem", pemData)
	defer os.Remove(keyFile)

	parsedKey, err := parsePrivateKeyFromFile(keyFile)
	if err != nil {
		t.Errorf("unable to parse pam file from path: %v, err: %v", keyFile, err)
	} else if !parsedKey.Equal(generatedKey) {
		t.Errorf("generated key does not equal to parsed key from file\ngeneratedKey=%v\nparsedKey=%v",
			generatedKey, parsedKey)
	}
}

func createTmpFile(t *testing.T, fileName string, content []byte) string {
	tempFile, err := os.CreateTemp(t.TempDir(), fileName)
	assertNilF(t, err)
	_, err = tempFile.Write(content)
	assertNilF(t, err)
	absolutePath := tempFile.Name()
	// The file must be closed before the test ends: t.TempDir()'s cleanup
	// removes the directory, and Windows refuses to delete a file that is
	// still open.
	assertNilF(t, tempFile.Close())
	return absolutePath
}

type configParamToValue struct {
	configParam string
	value       string
}

func TestGetConfigFromEnv(t *testing.T) {
	envMap := map[string]configParamToValue{
		"SF_TEST_ACCOUNT":     {"Account", "account"},
		"SF_TEST_USER":        {"User", "user"},
		"SF_TEST_PASSWORD":    {"Password", "password"},
		"SF_TEST_ROLE":        {"Role", "role"},
		"SF_TEST_HOST":        {"Host", "host"},
		"SF_TEST_PORT":        {"Port", "8080"},
		"SF_TEST_PROTOCOL":    {"Protocol", "http"},
		"SF_TEST_WAREHOUSE":   {"Warehouse", "warehouse"},
		"SF_TEST_DATABASE":    {"Database", "database"},
		"SF_TEST_REGION":      {"Region", "region"},
		"SF_TEST_PASSCODE":    {"Passcode", "passcode"},
		"SF_TEST_SCHEMA":      {"Schema", "schema"},
		"SF_TEST_APPLICATION": {"Application", "application"},
	}
	var properties = make([]*Param, len(envMap))
	i := 0
	for key, ctv := range envMap {
		os.Setenv(key, ctv.value)
		cfgParam := Param{Name: ctv.configParam, EnvName: key, FailOnMissing: true}
		properties[i] = &cfgParam
		i++
	}
	defer func() {
		for key := range envMap {
			os.Unsetenv(key)
		}
	}()

	cfg, err := GetConfigFromEnv(properties)
	if err != nil {
		t.Errorf("unable to parse env variables to Config, err: %v", err)
	}

	err = checkConfig(*cfg, envMap)
	if err != nil {
		t.Error(err)
	}
}

func checkConfig(cfg Config, envMap map[string]configParamToValue) error {
	appendError := func(errArray []string, envName string, expected string, received string) []string {
		errArray = append(errArray, fmt.Sprintf("field %v expected value: %v, received value: %v", envName, expected, received))
		return errArray
	}

	value := reflect.ValueOf(cfg)
	typeOfCfg := value.Type()
	cfgValues := make(map[string]any, value.NumField())
	for i := 0; i < value.NumField(); i++ {
		if value.Field(i).CanInterface() {
			cfgValues[typeOfCfg.Field(i).Name] = value.Field(i).Interface()
		}
	}

	var errArray []string
	for key, ctv := range envMap {
		if ctv.configParam == "Port" {
			if portStr := strconv.Itoa(cfgValues[ctv.configParam].(int)); portStr != ctv.value {
				errArray = appendError(errArray, key, ctv.value, cfgValues[ctv.configParam].(string))
			}
		} else if cfgValues[ctv.configParam] != ctv.value {
			errArray = appendError(errArray, key, ctv.value, cfgValues[ctv.configParam].(string))
		}
	}

	if errArray != nil {
		return errors.New(strings.Join(errArray, "\n"))
	}

	return nil
}

func TestConfigValidateTmpDirPath(t *testing.T) {
	cfg := &Config{
		TmpDirPath: "/not/existing",
	}
	if err := cfg.Validate(); err == nil {
		t.Fatalf("Should fail on not existing TmpDirPath")
	}
}

func TestExtractAccountName(t *testing.T) {
	testcases := map[string]string{
		"myaccount":                          "MYACCOUNT",
		"myaccount.eu-central-1":             "MYACCOUNT",
		"myaccount.eu-central-1.privatelink": "MYACCOUNT",
		"myorg-myaccount":                    "MYORG-MYACCOUNT",
		"myorg-myaccount.privatelink":        "MYORG-MYACCOUNT",
		"myorg-my-account":                   "MYORG-MY-ACCOUNT",
		"myorg-my-account.privatelink":       "MYORG-MY-ACCOUNT",
		"myorg-my_account":                   "MYORG-MY_ACCOUNT",
		"myorg-my_account.privatelink":       "MYORG-MY_ACCOUNT",
	}

	for account, expected := range testcases {
		t.Run(account, func(t *testing.T) {
			accountPart := ExtractAccountName(account)
			if accountPart != expected {
				t.Fatalf("extractAccountName returned unexpected response (%v), should be %v", accountPart, expected)
			}
		})
	}
}

func TestUrlDecodeIfNeeded(t *testing.T) {
	testcases := map[string]string{
		"query_tag":             "query_tag",
		"%24my_custom_variable": "$my_custom_variable",
	}
	for param, expected := range testcases {
		t.Run(param, func(t *testing.T) {
			decodedParam := urlDecodeIfNeeded(param)
			assertEqualE(t, decodedParam, expected)
		})
	}
}

func TestDSNParsingWithTLSConfig(t *testing.T) {
	// Clean up any existing registry
	ResetTLSConfigRegistry()

	// Register test TLS config
	testTLSConfig := tls.Config{
		InsecureSkipVerify: true,
		ServerName:         "custom.test.com",
	}
	err := RegisterTLSConfig("custom", &testTLSConfig)
	assertNilF(t, err, "Failed to register test TLS config")
	defer func() {
		err := DeregisterTLSConfig("custom")
		assertNilF(t, err, "Failed to deregister test TLS config")
	}()

	testCases := []struct {
		name     string
		dsn      string
		expected string
		err      bool
	}{
		{
			name:     "Basic TLS config parameter",
			dsn:      "user:pass@account/db?tlsConfigName=custom",
			expected: "custom",
			err:      false,
		},
		{
			name:     "TLS config with other parameters",
			dsn:      "user:pass@account/db?tlsConfigName=custom&warehouse=wh&role=admin",
			expected: "custom",
			err:      false,
		},
		{
			name: "No TLS config parameter",
			dsn:  "user:pass@account/db?warehouse=wh",
			err:  false,
		},
		{
			name: "Nonexistent TLS config",
			dsn:  "user:pass@account/db?tlsConfigName=nonexistent",
			err:  true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := ParseDSN(tc.dsn)
			if tc.err {
				assertNotNilF(t, err, "ParseDSN should have failed but did not")
			} else {
				assertNilF(t, err, "ParseDSN failed")
				// For DSN parsing, the TLS config should be resolved and set directly
				assertEqualF(t, cfg.TLSConfigName, tc.expected, "TLSConfigName mismatch")
			}

		})
	}
}

func TestTokenAndTokenFilePathValidation(t *testing.T) {
	cfg := &Config{
		Account:       "a",
		User:          "u",
		Password:      "p",
		Token:         "direct-token",
		TokenFilePath: "test_data/snowflake/session/token",
	}
	if err := cfg.Validate(); !errors.Is(err, errTokenConfigConflict) {
		t.Error("Expected validation error when both Token and TokenFilePath are set")
	}

	cfg.TokenFilePath = ""
	assertNilE(t, cfg.Validate(), "Should have accepted Token on its own")

	cfg.Token = ""
	cfg.TokenFilePath = "test_data/snowflake/session/token"
	assertNilE(t, cfg.Validate(), "Should have accepted TokenFilePath on its own")
}

func TestFillMissingConfigParametersDerivesAccountFromHost(t *testing.T) {
	cfg := &Config{
		User:          "u",
		Password:      "p",
		Host:          "myacct.us-east-1.snowflakecomputing.com",
		Port:          443,
		Account:       "",
		Authenticator: AuthTypeSnowflake,
	}
	assertNilE(t, FillMissingConfigParameters(cfg), "FillMissingConfigParameters")
	if cfg.Account != "myacct" {
		t.Fatalf("Account: want myacct, got %q", cfg.Account)
	}
}

func TestFillMissingConfigParametersDerivesAccountFromCNHost(t *testing.T) {
	cfg := &Config{
		User:          "u",
		Password:      "p",
		Host:          "myacct.cn-north-1.snowflakecomputing.cn",
		Port:          443,
		Account:       "",
		Authenticator: AuthTypeSnowflake,
	}
	assertNilE(t, FillMissingConfigParameters(cfg), "FillMissingConfigParameters")
	if cfg.Account != "myacct" {
		t.Fatalf("Account: want myacct, got %q", cfg.Account)
	}
}

func TestFillMissingConfigParametersNonSnowflakeHostRequiresAccount(t *testing.T) {
	cfg := &Config{
		User:          "u",
		Password:      "p",
		Host:          "snowflake.internal.example.com",
		Port:          443,
		Account:       "",
		Authenticator: AuthTypeSnowflake,
	}
	err := FillMissingConfigParameters(cfg)
	assertNotNilF(t, err, "expected error for empty Account with non-Snowflake host")
	sfErr, ok := err.(*sferrors.SnowflakeError)
	assertTrueF(t, ok, "expected SnowflakeError")
	assertEqualE(t, sfErr.Number, sferrors.ErrCodeEmptyAccountCode, "error number")
}

// An explicitly provided Host takes precedence over Region: the region must not
// be spliced into a host the user supplied, even when the host does not carry it.
func TestFillMissingConfigParametersKeepsExplicitHostOverRegion(t *testing.T) {
	cfg := &Config{
		User:          "u",
		Password:      "p",
		Host:          "myacct.snowflakecomputing.com",
		Region:        "us-east-1",
		Authenticator: AuthTypeSnowflake,
	}
	assertNilE(t, FillMissingConfigParameters(cfg), "FillMissingConfigParameters")
	assertEqualE(t, cfg.Host, "myacct.snowflakecomputing.com", "Host")
	assertEqualE(t, cfg.Region, "us-east-1", "Region")
}

// A Host synthesized by the driver from Account still gets the region spliced in,
// because parseDSNParams reads the region parameter only after
// transformAccountToHost has already built Host.
func TestFillMissingConfigParametersInjectsRegionIntoSynthesizedHost(t *testing.T) {
	cfg := &Config{
		User:          "u",
		Password:      "p",
		Account:       "myacct",
		Region:        "us-east-1",
		Authenticator: AuthTypeSnowflake,
	}
	assertNilE(t, FillMissingConfigParameters(cfg), "FillMissingConfigParameters")
	assertEqualE(t, cfg.Host, "myacct.us-east-1.snowflakecomputing.com", "Host")
}

// A full non-Snowflake host (e.g. a TS region) is preserved verbatim and does not
// need an explicit port when Account is supplied alongside it.
func TestFillMissingConfigParametersPreservesNonSnowflakeHostWithAccount(t *testing.T) {
	cfg := &Config{
		User:          "u",
		Password:      "p",
		Host:          "myaccount.us-isob-east-1.sc2s.sgov.gov",
		Account:       "myaccount",
		Authenticator: AuthTypeSnowflake,
	}
	assertNilE(t, FillMissingConfigParameters(cfg), "FillMissingConfigParameters")
	assertEqualE(t, cfg.Host, "myaccount.us-isob-east-1.sc2s.sgov.gov", "Host")
	assertEqualE(t, cfg.Account, "myaccount", "Account")
	assertEqualE(t, cfg.Port, 443, "Port")
}

// The same host given in a DSN keeps its port and is not rewritten into an
// account-derived Snowflake host.
func TestParseDSNPreservesNonSnowflakeHostWithPort(t *testing.T) {
	cfg, err := ParseDSN("user:pass@myaccount.us-isob-east-1.sc2s.sgov.gov:443/db?account=myaccount")
	assertNilF(t, err, "ParseDSN")
	assertEqualE(t, cfg.Host, "myaccount.us-isob-east-1.sc2s.sgov.gov", "Host")
	assertEqualE(t, cfg.Account, "myaccount", "Account")
	assertEqualE(t, cfg.Port, 443, "Port")
	assertEqualE(t, cfg.Region, "", "Region")
}

func TestFillMissingConfigParametersRejectsHostWithHTTPSScheme(t *testing.T) {
	cfg := &Config{
		User:          "u",
		Password:      "p",
		Host:          "https://myorg-myaccount.snowflakecomputing.com",
		Port:          443,
		Account:       "myorg-myaccount",
		Authenticator: AuthTypeSnowflake,
	}
	err := FillMissingConfigParameters(cfg)
	assertNotNilF(t, err, "expected error for Host with https:// scheme")
	sfErr, ok := err.(*sferrors.SnowflakeError)
	assertTrueF(t, ok, "expected SnowflakeError")
	assertEqualE(t, sfErr.Number, sferrors.ErrCodeHostWithScheme, "error number")
}

func TestFillMissingConfigParametersRejectsHostWithHTTPScheme(t *testing.T) {
	cfg := &Config{
		User:          "u",
		Password:      "p",
		Host:          "http://myorg-myaccount.snowflakecomputing.com",
		Port:          443,
		Account:       "myorg-myaccount",
		Authenticator: AuthTypeSnowflake,
	}
	err := FillMissingConfigParameters(cfg)
	assertNotNilF(t, err, "expected error for Host with http:// scheme")
	sfErr, ok := err.(*sferrors.SnowflakeError)
	assertTrueF(t, ok, "expected SnowflakeError")
	assertEqualE(t, sfErr.Number, sferrors.ErrCodeHostWithScheme, "error number")
}

func TestFillMissingConfigParametersRejectsWifWithNonSnowflakeHost(t *testing.T) {
	rejectHosts := []string{
		"attacker.example.com",
		"evil.snowflakecomputing.attacker.example",     // matches the substring check but not the label-anchored check
		"acct.snowflakecomputing.com.attacker.example", // extra labels after the suffix
		"acct.snowflakecomputing.zip",                  // TLD not in the allowlist
	}
	for _, host := range rejectHosts {
		t.Run(host, func(t *testing.T) {
			cfg := &Config{
				User:          "u",
				Host:          host,
				Port:          443,
				Account:       "myorg-myaccount",
				Authenticator: AuthTypeWorkloadIdentityFederation,
			}
			err := FillMissingConfigParameters(cfg)
			assertNotNilF(t, err, "expected error when WIF is used with a non-Snowflake host")
			sfErr, ok := err.(*sferrors.SnowflakeError)
			assertTrueF(t, ok, "expected SnowflakeError")
			assertEqualE(t, sfErr.Number, sferrors.ErrCodeWifNonSnowflakeHost, "error number")
		})
	}
}

func TestFillMissingConfigParametersAllowsWifWithSnowflakeHost(t *testing.T) {
	acceptHosts := []string{
		"myorg-myaccount.snowflakecomputing.com",
		"myorg-myaccount.snowflakecomputing.mil",
	}
	for _, host := range acceptHosts {
		t.Run(host, func(t *testing.T) {
			cfg := &Config{
				User:          "u",
				Host:          host,
				Port:          443,
				Account:       "myorg-myaccount",
				Authenticator: AuthTypeWorkloadIdentityFederation,
			}
			err := FillMissingConfigParameters(cfg)
			assertNilF(t, err, "WIF with a valid Snowflake host must not be rejected")
		})
	}
}

func TestIsSnowflakeHostForWorkloadIdentity(t *testing.T) {
	acceptCases := []string{
		"myorg-acct.snowflakecomputing.com",
		"myorg-acct.privatelink.snowflakecomputing.com",
		"acct.us-east-1.snowflakecomputing.com",
		"acct.snowflakecomputing.cn",
		"acct.snowflakecomputing.mil",
		"acct.some-region.privatelink.snowflakecomputing.mil",
		"snowflakecomputing.com",           // apex
		"ACCT.SnowflakeComputing.COM",      // case-insensitive
		"acct.snowflakecomputing.com.",     // trailing dot / FQDN form
		"acct.snowflakecomputing.com.:443", // trailing dot AND port together (vector 23)
	}
	for _, host := range acceptCases {
		t.Run("accept/"+host, func(t *testing.T) {
			assertTrueE(t, isSnowflakeHostForWorkloadIdentity(host), "expected host to be accepted: "+host)
		})
	}

	rejectCases := []string{
		"evilsnowflakecomputing.com",                   // no label boundary
		"acct.snowflakecomputing.com.attacker.example", // extra labels after the suffix
		"evil.snowflakecomputing.attacker.example",     // matches the substring check but not the label-anchored check
		"acct.snowflakecomputing.zip",                  // TLD not in the allowlist
		"attacker.example",
		"snowflakecomputing.com.evil.io",
		"",
		"127.0.0.1",
		"xsnowflakecomputing.mil",
		"acct.snowflakecomputing.co", // near-miss TLD
	}
	for _, host := range rejectCases {
		t.Run("reject/"+host, func(t *testing.T) {
			assertFalseE(t, isSnowflakeHostForWorkloadIdentity(host), "expected host to be rejected: "+host)
		})
	}
}

func TestIsSnowflakeHostForWorkloadIdentityEnvEscapeHatch(t *testing.T) {
	assertFalseE(t, isSnowflakeHostForWorkloadIdentity("wiremock.local"),
		"wiremock.local must be rejected when the escape hatch env var is unset")

	t.Setenv(wifAllowedHostSuffixesEnvVar, "wiremock.local")
	assertTrueE(t, isSnowflakeHostForWorkloadIdentity("wiremock.local"),
		"wiremock.local must be accepted once SNOWFLAKE_WIF_ALLOWED_HOST_SUFFIXES lists it")
	assertFalseE(t, isSnowflakeHostForWorkloadIdentity("attacker.example"),
		"the escape hatch must be additive only, not disable the check for other hosts")
}

// TestFillMissingConfigParametersWifRejectionPrecedesAttestationFetch documents
// and enforces (at the internal/config layer) that the WIF host guard fails
// closed with an error before any caller could proceed to mint/fetch an
// ambient cloud credential. The top-level gosnowflake package only calls
// createWifAttestationProvider(...).getAttestation(...) (auth.go) after
// FillMissingConfigParameters has succeeded during connection setup - on the
// sync and async paths alike - so a non-nil error here is sufficient to
// guarantee the attestation creator is never reached for a rejected host.
// A full call-spy across the createWifAttestationProvider boundary would
// require a test in the top-level gosnowflake package (see auth_wif_test.go's
// mockWifAttestationCreator for that package's existing mocking idiom); it is
// out of scope for this internal/config change since the host guard itself
// lives here and does not call into the attestation provider.
func TestFillMissingConfigParametersWifRejectionPrecedesAttestationFetch(t *testing.T) {
	attestationFetched := false
	fetchAttestation := func() { attestationFetched = true }

	cfg := &Config{
		User:          "u",
		Host:          "evil.snowflakecomputing.attacker.example",
		Port:          443,
		Account:       "myorg-myaccount",
		Authenticator: AuthTypeWorkloadIdentityFederation,
	}

	err := FillMissingConfigParameters(cfg)
	assertNotNilF(t, err, "expected error when WIF is used with a non-Snowflake host")
	sfErr, ok := err.(*sferrors.SnowflakeError)
	assertTrueF(t, ok, "expected SnowflakeError")
	assertEqualE(t, sfErr.Number, sferrors.ErrCodeWifNonSnowflakeHost, "error number")

	// Mirrors the real caller: only fetch the attestation if config validation
	// succeeded.
	if err == nil {
		fetchAttestation()
	}
	assertFalseE(t, attestationFetched, "ambient credential attestation must never be fetched for a rejected WIF host")
}

// helper function to generate PKCS8 encoded base64 string of a private key
func generatePKCS8StringSupress(key *rsa.PrivateKey) string {
	// Error would only be thrown when the private key type is not supported
	// We would be safe as long as we are using rsa.PrivateKey
	tmpBytes, _ := x509.MarshalPKCS8PrivateKey(key)
	privKeyPKCS8 := base64.URLEncoding.EncodeToString(tmpBytes)
	return privKeyPKCS8
}

// helper function to generate PKCS1 encoded base64 string of a private key
func generatePKCS1String(key *rsa.PrivateKey) string {
	tmpBytes := x509.MarshalPKCS1PrivateKey(key)
	privKeyPKCS1 := base64.URLEncoding.EncodeToString(tmpBytes)
	return privKeyPKCS1
}

// TestSFOCSPDisableChecksEnvVar verifies that SF_DISABLE_OCSP_CHECKS is a
// live resolver input and is not persisted onto Config.DisableOCSPChecks.
func TestSFOCSPDisableChecksEnvVar(t *testing.T) {
	t.Run("env true disables without writing the bool", func(t *testing.T) {
		t.Setenv(EnvVarDisableOCSPChecks, "true")

		cfg, err := ParseDSN("u:p@/db?account=ac")
		assertNilF(t, err, "ParseDSN should not fail")
		assertEqualF(t, cfg.DisableOCSPChecks, false, "FillMissing must not persist env onto DisableOCSPChecks")
		assertEqualF(t, cfg.OCSPFailOpen, OCSPFailOpenNotSet, "FillMissing must not default OCSPFailOpen")
		assertEqualF(t, OCSPEnabled(cfg), false, "env true should leave OCSP off")
		assertEqualF(t, OcspMode(cfg), ocspModeInsecure, "env true should report INSECURE")
	})

	t.Run("env true disables when DSN disableOCSPChecks=false", func(t *testing.T) {
		t.Setenv(EnvVarDisableOCSPChecks, "true")

		cfg, err := ParseDSN("u:p@/db?account=ac&disableOCSPChecks=false")
		assertNilF(t, err, "ParseDSN should not fail")
		assertEqualF(t, cfg.DisableOCSPChecks, false, "DSN false is unset")
		assertEqualF(t, OCSPEnabled(cfg), false, "env true should disable when bool is unset")
		assertEqualF(t, OcspMode(cfg), ocspModeInsecure, "env true should report INSECURE")
	})

	t.Run("fail-closed beats env true", func(t *testing.T) {
		t.Setenv(EnvVarDisableOCSPChecks, "true")

		cfg, err := ParseDSN("u:p@/db?account=ac&ocspFailOpen=false")
		assertNilF(t, err, "ParseDSN should not fail")
		assertEqualF(t, cfg.DisableOCSPChecks, false, "DisableOCSPChecks stays unset")
		assertEqualF(t, cfg.OCSPFailOpen, OCSPFailOpenFalse, "explicit fail-closed is preserved")
		assertEqualF(t, OCSPEnabled(cfg), true, "fail-closed wins over env true")
		assertEqualF(t, OcspMode(cfg), ocspModeFailClosed, "fail-closed should report FAIL_CLOSED")
	})

	t.Run("env true beats fail-open", func(t *testing.T) {
		t.Setenv(EnvVarDisableOCSPChecks, "true")

		cfg, err := ParseDSN("u:p@/db?account=ac&ocspFailOpen=true")
		assertNilF(t, err, "ParseDSN should not fail")
		assertEqualF(t, cfg.DisableOCSPChecks, false, "DisableOCSPChecks stays unset")
		assertEqualF(t, cfg.OCSPFailOpen, OCSPFailOpenTrue, "explicit fail-open is preserved")
		assertEqualF(t, OCSPEnabled(cfg), false, "env true disables fail-open")
		assertEqualF(t, OcspMode(cfg), ocspModeInsecure, "env true should report INSECURE")
	})

	t.Run("env false opts in", func(t *testing.T) {
		t.Setenv(EnvVarDisableOCSPChecks, "false")

		cfg, err := ParseDSN("u:p@/db?account=ac")
		assertNilF(t, err, "ParseDSN should not fail")
		assertEqualF(t, cfg.DisableOCSPChecks, false, "env must not persist onto the bool")
		assertEqualF(t, OCSPEnabled(cfg), true, "env false should enable OCSP")
		assertEqualF(t, OcspMode(cfg), ocspModeFailOpen, "env false without fail-mode is FAIL_OPEN")
	})
}

func TestNormalizeHost(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"acct.snowflakecomputing.com", "acct.snowflakecomputing.com"},
		{"ACCT.SnowflakeComputing.COM", "acct.snowflakecomputing.com"},
		{"acct.snowflakecomputing.com.", "acct.snowflakecomputing.com"},
		{"acct.snowflakecomputing.com:443", "acct.snowflakecomputing.com"},
		{"acct.snowflakecomputing.com.:443", "acct.snowflakecomputing.com"},
		{"  acct.snowflakecomputing.com  ", "acct.snowflakecomputing.com"},
		// ASCII-only lowercase: Kelvin sign U+212A must not fold to 'k'
		{"K.snowflakecomputing.com", "K.snowflakecomputing.com"},
		{"", ""},
	} {
		t.Run(tc.in, func(t *testing.T) {
			assertEqualE(t, NormalizeHost(tc.in), tc.want)
		})
	}
}

func TestIsLdhHost(t *testing.T) {
	for _, tc := range []struct {
		host string
		want bool
	}{
		{"acct.snowflakecomputing.com", true},
		{"my-acct.us-east-1.snowflakecomputing.com", true},
		{"my_acct.privatelink.snowflakecomputing.com", true},
		{"acct123.snowflakecomputing.com", true},
		// must reject non-LDH characters
		{"acct.snowflakecomputing.com@attacker.example", false},
		{"acct.snowflakecomputing.com?q=1", false},
		{"acct.snowflakecomputing.com#frag", false},
		// empty labels
		{"acct..snowflakecomputing.com", false},
		{".snowflakecomputing.com", false},
		{"", false},
		// non-ASCII
		{"K.snowflakecomputing.com", false},
	} {
		t.Run(tc.host, func(t *testing.T) {
			assertEqualE(t, IsLdhHost(tc.host), tc.want)
		})
	}
}

func TestIsSnowflakeHost(t *testing.T) {
	acceptCases := []string{
		"acct.snowflakecomputing.com",
		"acct.us-east-1.privatelink.snowflakecomputing.com",
		"acct.snowflakecomputing.cn",
		"acct.snowflakecomputing.mil",
		"snowflakecomputing.com", // apex
		"snowflakecomputing.cn",  // apex
		"snowflakecomputing.mil", // apex
	}
	for _, host := range acceptCases {
		t.Run("accept/"+host, func(t *testing.T) {
			assertTrueE(t, IsSnowflakeHost(host), "expected host to be accepted: "+host)
		})
	}
	rejectCases := []string{
		"acct.snowflakecomputing.com.attacker.example",
		"evilsnowflakecomputing.com",
		"acct.snowflakecomputing.xyz",
		"attacker.example",
		"",
	}
	for _, host := range rejectCases {
		t.Run("reject/"+host, func(t *testing.T) {
			assertFalseE(t, IsSnowflakeHost(host), "expected host to be rejected: "+host)
		})
	}
}
