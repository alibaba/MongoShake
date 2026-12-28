package utils

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/alibaba/MongoShake/v2/unit_test_common"
)

var (
	testUrl    = unit_test_common.TestUrl
	testUrlSsl = unit_test_common.TestUrlSsl
)

func TestBlockMongoUrlPassword(t *testing.T) {
	var nr int
	{
		fmt.Printf("TestBlockMongoUrlPassword case %d.\n", nr)
		nr++

		output := BlockMongoUrlPassword("mongodb://username:password@address", "***")
		assert.Equal(t, output, "mongodb://username:***@address", "should be equal")
	}

	{
		fmt.Printf("TestBlockMongoUrlPassword case %d.\n", nr)
		nr++

		output := BlockMongoUrlPassword("username:password@address", "***")
		assert.Equal(t, output, "username:***@address", "should be equal")
	}

	{
		fmt.Printf("TestBlockMongoUrlPassword case %d.\n", nr)
		nr++

		output := BlockMongoUrlPassword("username:", "***")
		assert.Equal(t, output, "username:", "should be equal")
	}

	{
		fmt.Printf("TestBlockMongoUrlPassword case %d.\n", nr)
		nr++

		output := BlockMongoUrlPassword("mongodb://username:@", "***")
		assert.Equal(t, output, "mongodb://username:@", "should be equal")
	}

	{
		fmt.Printf("TestBlockMongoUrlPassword case %d.\n", nr)
		nr++

		output := BlockMongoUrlPassword("mongodb://username:password@address", "***********")
		assert.Equal(t, output, "mongodb://username:***********@address", "should be equal")
	}
}

func TestBlockMongoUrlPasswordMasksClientKeyPassword(t *testing.T) {
	cases := []struct {
		input    string
		expected string
	}{
		{
			input:    "mongodb://host:27017/?tlsCertificateKeyFilePassword=topsecret&appName=ckpt",
			expected: "mongodb://host:27017/?tlsCertificateKeyFilePassword=***&appName=ckpt",
		},
		{
			input:    "mongodb://host:27017/?sslClientCertificateKeyPassword=aliassecret",
			expected: "mongodb://host:27017/?sslClientCertificateKeyPassword=***",
		},
		{
			input:    "mongodb://host:27017/?appName=src&TLSCertificateKeyFilePassword=case-secret",
			expected: "mongodb://host:27017/?appName=src&TLSCertificateKeyFilePassword=***",
		},
		{
			input:    "mongodb://host:27017/?tlsCertificateKeyFilePassword=first;sslClientCertificateKeyPassword=second",
			expected: "mongodb://host:27017/?tlsCertificateKeyFilePassword=***;sslClientCertificateKeyPassword=***",
		},
		{
			input:    "mongodb://user:pass@host:27017/?tlsCertificateKeyFilePassword=key-secret",
			expected: "mongodb://user:***@host:27017/?tlsCertificateKeyFilePassword=***",
		},
		{
			input:    "mongodb://host:27017/?tlsCertificateKeyFilePassword=",
			expected: "mongodb://host:27017/?tlsCertificateKeyFilePassword=",
		},
		{
			input:    "mongodb://host:27017/?tlsCertificateKeyFile%50assword=encoded-key-secret&appName=ckpt",
			expected: "mongodb://host:27017/?tlsCertificateKeyFile%50assword=***&appName=ckpt",
		},
		{
			input:    "mongodb://host:27017/?sslClientCertificateKeyPassword=key-secret#suffix&appName=ckpt",
			expected: "mongodb://host:27017/?sslClientCertificateKeyPassword=***&appName=ckpt",
		},
	}

	for _, tc := range cases {
		assert.Equal(t, tc.expected, BlockMongoUrlPassword(tc.input, "***"), tc.input)
	}
}

func TestMongoConn(t *testing.T) {
	var nr int
	{
		fmt.Printf("TestMongoConn case %d.\n", nr)
		nr++

		conn, err := NewMongoCommunityConn(testUrl, VarMongoConnectModePrimary, true, "", "", "")
		assert.Equal(t, err, nil, "should be equal")
		assert.Equal(t, conn != nil, true, "should be equal")
	}

	{
		fmt.Printf("TestMongoConn case %d.\n", nr)
		nr++

		if testUrlSsl == "" || unit_test_common.TestCaPem == "" {
			t.Skip("set MONGOSHAKE_TEST_URL_SSL and MONGOSHAKE_TEST_CA_PEM to run this case")
		}
		conn, err := NewMongoCommunityConn(testUrlSsl, VarMongoConnectModePrimary, true, "", "", unit_test_common.TestCaPem)
		assert.Equal(t, err, nil, "should be equal")
		assert.Equal(t, conn != nil, true, "should be equal")
	}
}
