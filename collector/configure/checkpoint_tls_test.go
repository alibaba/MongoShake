package conf

import "testing"

func TestCheckpointStorageRootCAFile(t *testing.T) {
	cases := []struct {
		name     string
		config   Configuration
		expected string
	}{
		{
			name: "explicit checkpoint URL uses checkpoint CA",
			config: Configuration{
				MongoUrls:                              []string{"mongodb://source-a"},
				CheckpointStorageUrl:                   "mongodb://checkpoint-b",
				MongoSslRootCaFile:                     "/ca/source.pem",
				CheckpointStorageUrlMongoSslRootCaFile: "/ca/checkpoint.pem",
			},
			expected: "/ca/checkpoint.pem",
		},
		{
			name: "explicit checkpoint URL does not inherit source CA",
			config: Configuration{
				MongoUrls:                              []string{"mongodb://source-a"},
				CheckpointStorageUrl:                   "mongodb://checkpoint-b",
				MongoSslRootCaFile:                     "/ca/source.pem",
				CheckpointStorageUrlMongoSslRootCaFile: "",
			},
			expected: "",
		},
		{
			name: "explicit checkpoint URL matching source uses source CA",
			config: Configuration{
				MongoUrls:                              []string{"mongodb://source-a"},
				CheckpointStorageUrl:                   "mongodb://source-a",
				MongoSslRootCaFile:                     "/ca/source.pem",
				CheckpointStorageUrlMongoSslRootCaFile: "",
			},
			expected: "/ca/source.pem",
		},
		{
			name: "explicit checkpoint URL matching source host set with extra options uses source CA",
			config: Configuration{
				MongoUrls:                              []string{"mongodb://source-a:27017/?replicaSet=rs"},
				CheckpointStorageUrl:                   "mongodb://other-user:other-pass@source-a:27017/?replicaSet=rs&appName=ckpt",
				MongoSslRootCaFile:                     "/ca/source.pem",
				CheckpointStorageUrlMongoSslRootCaFile: "",
			},
			expected: "/ca/source.pem",
		},
		{
			name: "explicit checkpoint URL matching source default port uses source CA",
			config: Configuration{
				MongoUrls:                              []string{"mongodb://source-a/?replicaSet=rs"},
				CheckpointStorageUrl:                   "mongodb://source-a:27017/?replicaSet=rs&appName=ckpt",
				MongoSslRootCaFile:                     "/ca/source.pem",
				CheckpointStorageUrlMongoSslRootCaFile: "",
			},
			expected: "/ca/source.pem",
		},
		{
			name: "unescaped hash in legacy password still keeps distinct hosts apart",
			config: Configuration{
				MongoUrls:                              []string{"mongodb://user:pa#ss@source-a:27017/?replicaSet=rs"},
				CheckpointStorageUrl:                   "mongodb://user:pa#ss@checkpoint-b:27017/?replicaSet=rs",
				MongoSslRootCaFile:                     "/ca/source.pem",
				CheckpointStorageUrlMongoSslRootCaFile: "",
			},
			expected: "",
		},
		{
			name: "explicit checkpoint URL with different host does not inherit source CA",
			config: Configuration{
				MongoUrls:                              []string{"mongodb://source-a:27017/?replicaSet=rs"},
				CheckpointStorageUrl:                   "mongodb://checkpoint-b:27017/?replicaSet=rs&appName=ckpt",
				MongoSslRootCaFile:                     "/ca/source.pem",
				CheckpointStorageUrlMongoSslRootCaFile: "",
			},
			expected: "",
		},
		{
			name: "explicit checkpoint URL with different port does not inherit source CA",
			config: Configuration{
				MongoUrls:                              []string{"mongodb://source-a:27017/?replicaSet=rs"},
				CheckpointStorageUrl:                   "mongodb://source-a:27018/?replicaSet=rs&appName=ckpt",
				MongoSslRootCaFile:                     "/ca/source.pem",
				CheckpointStorageUrlMongoSslRootCaFile: "",
			},
			expected: "",
		},
		{
			name: "explicit checkpoint URL matching mongo_s_url uses source CA",
			config: Configuration{
				MongoSUrl:                              "mongodb://mongos-a",
				CheckpointStorageUrl:                   "mongodb://mongos-a",
				MongoSslRootCaFile:                     "/ca/source.pem",
				CheckpointStorageUrlMongoSslRootCaFile: "",
			},
			expected: "/ca/source.pem",
		},
		{
			name: "checkpoint CA configured explicitly takes precedence",
			config: Configuration{
				MongoUrls:                              []string{"mongodb://source-a"},
				CheckpointStorageUrl:                   "mongodb://source-a",
				MongoSslRootCaFile:                     "/ca/source.pem",
				CheckpointStorageUrlMongoSslRootCaFile: "/ca/checkpoint.pem",
			},
			expected: "/ca/checkpoint.pem",
		},
		{
			name: "source fallback without checkpoint CA uses source CA",
			config: Configuration{
				MongoUrls:                              []string{"mongodb://source-a"},
				CheckpointStorageUrl:                   "mongodb://source-a",
				MongoSslRootCaFile:                     "/ca/source.pem",
				CheckpointStorageUrlMongoSslRootCaFile: "",
			},
			expected: "/ca/source.pem",
		},
		{
			name: "source fallback keeps checkpoint CA when source CA is unset",
			config: Configuration{
				MongoUrls:                              []string{"mongodb://source-a"},
				CheckpointStorageUrl:                   "mongodb://source-a",
				CheckpointStorageUrlMongoSslRootCaFile: "/ca/checkpoint.pem",
			},
			expected: "/ca/checkpoint.pem",
		},
		{
			name: "default checkpoint fallback uses source CA before URL is populated",
			config: Configuration{
				MongoUrls:          []string{"mongodb://source-a"},
				MongoSslRootCaFile: "/ca/source.pem",
			},
			expected: "/ca/source.pem",
		},
		{
			name: "unix socket same name case difference still inherits source CA",
			config: Configuration{
				MongoUrls:            []string{"mongodb://%2Ftmp%2FFoo.sock/"},
				CheckpointStorageUrl: "mongodb://%2Ftmp%2Ffoo.sock/",
				MongoSslRootCaFile:   "/ca/source.pem",
			},
			expected: "/ca/source.pem",
		},
		{
			name:     "no CA configured",
			config:   Configuration{MongoUrls: []string{"mongodb://source-a"}, CheckpointStorageUrl: "mongodb://source-a"},
			expected: "",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.config.CheckpointStorageRootCAFile(); got != tc.expected {
				t.Fatalf("CheckpointStorageRootCAFile() = %q, want %q", got, tc.expected)
			}
		})
	}
}
