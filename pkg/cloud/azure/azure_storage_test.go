// Copyright 2019 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package azure

import (
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"net/url"
	"os"
	"path"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Azure/go-autorest/autorest/azure"
	"github.com/cockroachdb/cockroach/pkg/base"
	"github.com/cockroachdb/cockroach/pkg/cloud"
	"github.com/cockroachdb/cockroach/pkg/cloud/cloudpb"
	"github.com/cockroachdb/cockroach/pkg/cloud/cloudtestutils"
	"github.com/cockroachdb/cockroach/pkg/security/username"
	"github.com/cockroachdb/cockroach/pkg/settings/cluster"
	"github.com/cockroachdb/cockroach/pkg/testutils"
	"github.com/cockroachdb/cockroach/pkg/testutils/skip"
	"github.com/cockroachdb/cockroach/pkg/util/envutil"
	"github.com/cockroachdb/cockroach/pkg/util/leaktest"
	"github.com/cockroachdb/cockroach/pkg/util/log"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
)

type azureConfig struct {
	account, key, bucket, environment, clientID, clientSecret, tenantID string
}

func (a *azureConfig) filePath(f string) string {
	return a.filePathWithScheme("azure", f)
}

func (a *azureConfig) filePathWithScheme(scheme string, f string) string {
	uri := url.URL{Scheme: scheme, Host: a.bucket, Path: f}
	values := uri.Query()
	values.Add(AzureAccountNameParam, a.account)
	values.Add(AzureAccountKeyParam, a.key)
	values.Add(AzureEnvironmentKeyParam, a.environment)
	uri.RawQuery = values.Encode()
	return uri.String()
}

func (a *azureConfig) filePathClientAuth(f string) string {
	return a.filePathWithSchemeClientAuth("azure", f)
}

func (a *azureConfig) filePathWithSchemeClientAuth(scheme string, f string) string {
	uri := url.URL{Scheme: scheme, Host: a.bucket, Path: f}
	values := uri.Query()
	values.Add(AzureAccountNameParam, a.account)
	values.Add(AzureClientIDParam, a.clientID)
	values.Add(AzureClientSecretParam, a.clientSecret)
	values.Add(AzureTenantIDParam, a.tenantID)
	values.Add(AzureEnvironmentKeyParam, a.environment)
	uri.RawQuery = values.Encode()
	return uri.String()
}

func (a *azureConfig) filePathImplicitAuth(f string) string {
	return a.filePathWithSchemeImplicitAuth("azure", f)
}

func (a *azureConfig) filePathWithSchemeImplicitAuth(scheme string, f string) string {
	uri := url.URL{Scheme: scheme, Host: a.bucket, Path: f}
	values := uri.Query()
	values.Add(AzureAccountNameParam, a.account)
	values.Add(AzureEnvironmentKeyParam, a.environment)
	values.Add(cloud.AuthParam, cloud.AuthParamImplicit)
	uri.RawQuery = values.Encode()
	return uri.String()
}

func getAzureConfig() (azureConfig, error) {
	// NB: the Azure Account key must not be url encoded.
	cfg := azureConfig{
		account:      os.Getenv("AZURE_ACCOUNT_NAME"),
		key:          os.Getenv("AZURE_ACCOUNT_KEY"),
		bucket:       os.Getenv("AZURE_CONTAINER"),
		clientID:     os.Getenv("AZURE_CLIENT_ID"),
		clientSecret: os.Getenv("AZURE_CLIENT_SECRET"),
		tenantID:     os.Getenv("AZURE_TENANT_ID"),
		environment:  azure.PublicCloud.Name,
	}
	if cfg.account == "" || cfg.key == "" || cfg.bucket == "" || cfg.clientID == "" || cfg.clientSecret == "" || cfg.tenantID == "" {
		return azureConfig{}, errors.New(
			"AZURE_ACCOUNT_NAME, AZURE_ACCOUNT_KEY, AZURE_CONTAINER, AZURE_CLIENT_ID, AZURE_CLIENT_SECRET, AZURE_TENANT_ID must all be set")
	}
	if v, ok := os.LookupEnv(AzureEnvironmentKeyParam); ok {
		cfg.environment = v
	}
	return cfg, nil
}
func TestAzure(t *testing.T) {
	defer leaktest.AfterTest(t)()

	cfg, err := getAzureConfig()
	if err != nil {
		skip.IgnoreLint(t, "Test not configured for Azure")
		return
	}
	testID := cloudtestutils.NewTestID()
	testPath := fmt.Sprintf("backup-test-%d", testID)
	testListPath := fmt.Sprintf("listing-test-%d", testID)

	info := cloudtestutils.StoreInfo{
		URI:  cfg.filePath(testPath),
		User: username.RootUserName(),
	}
	cloudtestutils.CheckExportStore(t, info)
	info.URI = cfg.filePath(testListPath)
	cloudtestutils.CheckListFiles(t, info)

	// Client Secret auth
	info.URI = cfg.filePathClientAuth(testPath)
	cloudtestutils.CheckExportStore(t, info)
	info.URI = cfg.filePathClientAuth(testListPath)
	cloudtestutils.CheckListFiles(t, info)

	// Implicit auth
	info.URI = cfg.filePathImplicitAuth(testPath)
	cloudtestutils.CheckExportStore(t, info)
	info.URI = cfg.filePathImplicitAuth(testListPath)
	cloudtestutils.CheckListFiles(t, info)
}

func TestAzureSchemes(t *testing.T) {
	defer leaktest.AfterTest(t)()

	cfg, err := getAzureConfig()
	if err != nil {
		skip.IgnoreLint(t, "Test not configured for Azure")
	}
	for _, scheme := range []string{"azure", "azure-storage", "azure-blob"} {
		uri := cfg.filePathWithScheme(scheme, "not-used")
		_, err := cloud.ExternalStorageConfFromURI(uri, username.RootUserName())
		require.NoError(t, err)

		uriClientAuth := cfg.filePathWithSchemeClientAuth(scheme, "not-used")
		_, err = cloud.ExternalStorageConfFromURI(uriClientAuth, username.RootUserName())
		require.NoError(t, err)

		uriImplicitAuth := cfg.filePathWithSchemeImplicitAuth(scheme, "not-used")
		_, err = cloud.ExternalStorageConfFromURI(uriImplicitAuth, username.RootUserName())
		require.NoError(t, err)
	}
}

func TestAzureFaultInjection(t *testing.T) {
	defer leaktest.AfterTest(t)()

	cfg, err := getAzureConfig()
	if err != nil {
		skip.IgnoreLint(t, "Test not configured for Azure")
		return
	}

	// Enable cloud transport logging.
	defer log.Scope(t).Close(t)
	testutils.SetVModule(t, "cloud_logging_transport=1")

	testID := cloudtestutils.NewTestID()
	uri := cfg.filePathImplicitAuth(fmt.Sprintf("%d-fault-injection-test", testID))

	// Inject faults for 15-45 seconds after the storage is opened. No stall
	// begins before the window opens, so with a stall timeout as long as the
	// window, a stalled read is reopened after the window closes and stalls at
	// most once.
	middleware := cloudtestutils.BrownoutMiddleware(
		time.Second*15, time.Second*45, cloudtestutils.BrownoutStallBodies())

	conf, err := cloud.ExternalStorageConfFromURI(uri, username.RootUserName())
	require.NoError(t, err)

	settings := cluster.MakeTestingClusterSettings()
	cloud.ReadStallTimeout.Override(context.Background(), &settings.SV, 30*time.Second)

	args := cloud.EarlyBootExternalStorageContext{
		IOConf:          base.ExternalIODirConfig{},
		Settings:        settings,
		Options:         nil,
		Limiters:        nil,
		MetricsRecorder: cloud.NilMetrics,
		HttpMiddleware:  middleware,
	}

	storage, err := makeAzureStorage(context.Background(), args, conf)
	require.NoError(t, err)
	defer storage.Close()

	cloudtestutils.RunCloudNemesisTest(t, storage)
}

// TestAzureBlobReadRange verifies that blobReadRange bounds the download to the
// caller's LengthHint and signals io.EOF once a resumed read has advanced past
// the requested end.
func TestAzureBlobReadRange(t *testing.T) {
	defer leaktest.AfterTest(t)()

	for _, tc := range []struct {
		name          string
		offset        int64
		lengthHint    int64
		pos           int64
		expectedRange azblob.HTTPRange
		expectedEOF   bool
	}{
		{
			name:          "no hint reads to end of blob",
			offset:        0,
			lengthHint:    0,
			pos:           0,
			expectedRange: azblob.HTTPRange{Offset: 0, Count: 0},
		},
		{
			name:          "no hint with resumed position",
			offset:        0,
			lengthHint:    0,
			pos:           100,
			expectedRange: azblob.HTTPRange{Offset: 100, Count: 0},
		},
		{
			name:          "hint bounds initial read",
			offset:        0,
			lengthHint:    10,
			pos:           0,
			expectedRange: azblob.HTTPRange{Offset: 0, Count: 10},
		},
		{
			name:          "hint with offset bounds initial read",
			offset:        5,
			lengthHint:    10,
			pos:           5,
			expectedRange: azblob.HTTPRange{Offset: 5, Count: 10},
		},
		{
			name:          "resumed read shrinks remaining count",
			offset:        5,
			lengthHint:    10,
			pos:           8,
			expectedRange: azblob.HTTPRange{Offset: 8, Count: 7},
		},
		{
			name:        "resumed read at end returns EOF",
			offset:      5,
			lengthHint:  10,
			pos:         15,
			expectedEOF: true,
		},
		{
			name:        "resumed read past end returns EOF",
			offset:      5,
			lengthHint:  10,
			pos:         20,
			expectedEOF: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, err := blobReadRange(tc.offset, tc.lengthHint, tc.pos)
			if tc.expectedEOF {
				require.ErrorIs(t, err, io.EOF)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.expectedRange, r)
		})
	}
}

func TestAntagonisticAzureRead(t *testing.T) {
	defer leaktest.AfterTest(t)()

	cfg, err := getAzureConfig()
	if err != nil {
		skip.IgnoreLint(t, "Test not configured for Azure")
		return
	}
	testSettings := cluster.MakeTestingClusterSettings()
	testID := cloudtestutils.NewTestID()
	antagonistPath := fmt.Sprintf("antagonistic-read-%d", testID)

	conf, err := cloud.ExternalStorageConfFromURI(
		cfg.filePath(antagonistPath), username.RootUserName())
	require.NoError(t, err)

	cloudtestutils.CheckAntagonisticRead(t, conf, testSettings)

	clientAuthConf, err := cloud.ExternalStorageConfFromURI(
		cfg.filePathClientAuth(antagonistPath), username.RootUserName())
	require.NoError(t, err)

	cloudtestutils.CheckAntagonisticRead(t, clientAuthConf, testSettings)

	implicitAuthConf, err := cloud.ExternalStorageConfFromURI(
		cfg.filePathImplicitAuth(antagonistPath), username.RootUserName())
	require.NoError(t, err)

	cloudtestutils.CheckAntagonisticRead(t, implicitAuthConf, testSettings)
}

func TestParseAzureURL(t *testing.T) {
	defer leaktest.AfterTest(t)()
	t.Run("Defaults to Public Cloud when AZURE_ENVIRONEMNT unset", func(t *testing.T) {
		u, err := url.Parse("azure://container/path?AZURE_ACCOUNT_NAME=account&AZURE_ACCOUNT_KEY=key")
		require.NoError(t, err)

		sut, err := parseAzureURL(u)
		require.NoError(t, err)

		require.Equal(t, azure.PublicCloud.Name, sut.AzureConfig.Environment)
	})

	t.Run("Parses client-secret auth params", func(t *testing.T) {
		u, err := url.Parse("azure://container/path?AZURE_ACCOUNT_NAME=account&AZURE_CLIENT_ID=client&AZURE_CLIENT_SECRET=secret&AZURE_TENANT_ID=tenant")
		require.NoError(t, err)

		_, err = parseAzureURL(u)
		require.NoError(t, err)
	})

	t.Run("Rejects combined client-secret auth params and ACCOUNT_KEY", func(t *testing.T) {
		u, err := url.Parse("azure://container/path?AZURE_ACCOUNT_NAME=account&AZURE_ACCOUNT_KEY=key&AZURE_CLIENT_ID=client&AZURE_CLIENT_SECRET=secret&AZURE_TENANT_ID=tenant")
		require.NoError(t, err)

		_, err = parseAzureURL(u)
		require.Error(t, err)

	})

	t.Run("Parses implicit auth param", func(t *testing.T) {
		u, err := url.Parse("azure://container/path?AZURE_ACCOUNT_NAME=account&AUTH=implicit")
		require.NoError(t, err)

		_, err = parseAzureURL(u)
		require.NoError(t, err)
	})

	t.Run("Can Override AZURE_ENVIRONMENT", func(t *testing.T) {
		u, err := url.Parse("azure-storage://container/path?AZURE_ACCOUNT_NAME=account&AZURE_ACCOUNT_KEY=key&AZURE_ENVIRONMENT=AzureUSGovernmentCloud")
		require.NoError(t, err)

		sut, err := parseAzureURL(u)
		require.NoError(t, err)

		require.Equal(t, azure.USGovernmentCloud.Name, sut.AzureConfig.Environment)
	})
}

func TestMakeAzureStorageURLFromEnvironment(t *testing.T) {
	defer leaktest.AfterTest(t)()
	for _, tt := range []struct {
		environment string
		expected    string
	}{
		{environment: azure.PublicCloud.Name, expected: "https://account.blob.core.windows.net/container"},
		{environment: azure.USGovernmentCloud.Name, expected: "https://account.blob.core.usgovcloudapi.net/container"},
	} {
		t.Run(tt.environment, func(t *testing.T) {
			testSettings := cluster.MakeTestingClusterSettings()
			sut, err := makeAzureStorage(context.Background(), cloud.EarlyBootExternalStorageContext{Settings: testSettings}, cloudpb.ExternalStorage{
				AzureConfig: &cloudpb.ExternalStorage_Azure{
					Container:   "container",
					Prefix:      "path",
					AccountName: "account",
					AccountKey:  base64.StdEncoding.EncodeToString([]byte("key")),
					Environment: tt.environment,
				},
			})

			require.NoError(t, err)
			require.Equal(t, tt.expected, sut.(*azureStorage).container.URL())
		})
	}
}

func TestAzureStorageFileImplicitAuth(t *testing.T) {
	defer leaktest.AfterTest(t)()

	cfg, err := getAzureConfig()
	if err != nil {
		skip.IgnoreLint(t, "Test not configured for Azure")
		return
	}
	testID := cloudtestutils.NewTestID()

	cleanup := envutil.TestSetEnv(t, "AZURE_CLIENT_ID", "")
	defer cleanup()

	testPath := fmt.Sprintf("backup-test-%d", testID)
	testListPath := fmt.Sprintf("listing-test-%d", testID)

	info := cloudtestutils.StoreInfo{
		URI:  cfg.filePathImplicitAuth(testPath),
		User: username.RootUserName(),
	}
	cloudtestutils.CheckNoPermission(t, info)

	tmpDir, cleanup2 := testutils.TempDir(t)
	defer cleanup2()

	credFile := path.Join(tmpDir, "credentials.json")
	require.NoError(t, writeAzureCredentialsFile(credFile, cfg.tenantID, cfg.clientID, cfg.clientSecret))

	cleanup3 := envutil.TestSetEnv(t, "COCKROACH_AZURE_APPLICATION_CREDENTIALS_FILE", credFile)
	defer cleanup3()

	cloudtestutils.CheckExportStore(t, info)
	info.URI = cfg.filePathImplicitAuth(testListPath)
	cloudtestutils.CheckListFiles(t, info)
}
