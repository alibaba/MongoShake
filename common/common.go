package utils

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"

	"github.com/nightlyone/lockfile"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"

	l "github.com/alibaba/MongoShake/v2/pkg/log"
)

// Build info
var BRANCH = "$"
var SIGNALPROFILE = "$"
var SIGNALSTACK = "$"

const (
	GlobalDiagnosticPath = "diagnostic"
	GolangSecurityTime   = "2006-01-02T15:04:05Z"
	defaultLogDir        = "logs"
	defaultLogFile       = "mongoshake.log"

	WorkGood       uint64 = 0
	GetReady       uint64 = 1
	FetchBad       uint64 = 2
	TunnelSendBad  uint64 = 4
	TunnelSyncBad  uint64 = 8
	ReplicaExecBad uint64 = 16

	MajorityWriteConcern = "majority"

	Int32max = (int64(1) << 32) - 1
)

var (
	AppDatabase         = VarCheckpointStorageDbReplicaDefault
	APPConflictDatabase = VarCheckpointStorageDbReplicaDefault + "_conflict"
)

func init() {
	// prepare global folders
	Mkdirs(GlobalDiagnosticPath /*, GlobalStoragePath*/)
}

func RunStatusMessage(status uint64) string {
	switch status {
	case WorkGood:
		return "Good"
	case GetReady:
		return "prepare for ready"
	case FetchBad:
		return "can't fetch oplog from source MongoDB"
	case TunnelSendBad:
		return "collector send oplog to tunnel failed"
	case TunnelSyncBad:
		return "receiver fetch from tunnel failed"
	case ReplicaExecBad:
		return "receiver replica executed failed"
	default:
		return "unknown"
	}
}

// InitialLogger initialize logger
//
// verbose: where log goes to: 0 - file，1 - file+stdout，2 - stdout
func InitialLogger(logDir, logFile, level string, logFlush bool, verbose int) error {
	return InitialLoggerWithRotation(logDir, logFile, level, logFlush, verbose, 20, 7)
}

func InitialLoggerWithRotation(logDir, logFile, level string,
	logFlush bool, verbose, maxSizeMB, maxAge int) error {
	if logDir == "" {
		logDir = defaultLogDir
	}
	if logFile == "" {
		logFile = defaultLogFile
	}

	if verbose != 2 {
		if err := os.MkdirAll(logDir, os.ModeDir|os.ModePerm); err != nil {
			return fmt.Errorf("create log.dir[%v] failed[%v]", logDir, err)
		}
	}

	return l.New(level, logDir, logFile, logFlush, maxSizeMB, maxAge, verbose)
}

func WritePid(id string) (err error) {
	var lock lockfile.Lockfile
	lock, err = lockfile.New(id)
	if err != nil {
		return err
	}
	if err = lock.TryLock(); err != nil {
		return err
	}

	return nil
}

func DelayFor(ms int64) {
	YieldInMs(ms)
}

// SafeMongoTarget returns a strictly validated scheme+hosts identifier with no
// userinfo, path or query options. It never performs DNS resolution and falls
// back to a fixed placeholder for malformed or ambiguous URLs so logs never
// echo credential-bearing input.
const mongoTargetPlaceholder = "<mongo-target>"

func SafeMongoTarget(rawURL string) string {
	const placeholder = mongoTargetPlaceholder
	scheme, rest, ok := strings.Cut(rawURL, "://")
	if !ok || (scheme != "mongodb" && scheme != "mongodb+srv") {
		return placeholder
	}
	// Authority ends at the first path/query/fragment delimiter. Any '@' after
	// that boundary is ambiguous (the driver scans the whole string for '@'),
	// so reject the URI instead of guessing.
	authorityEnd := strings.IndexAny(rest, "/?#")
	authority := rest
	tail := ""
	if authorityEnd >= 0 {
		authority = rest[:authorityEnd]
		tail = rest[authorityEnd:]
	}
	if strings.Contains(tail, "@") || strings.Count(authority, "@") > 1 {
		return placeholder
	}
	if at := strings.Index(authority, "@"); at >= 0 {
		authority = authority[at+1:]
	}
	if !isStrictMongoHostList(authority, scheme == "mongodb+srv") {
		return placeholder
	}
	return scheme + "://" + authority
}

// safeMongoTargetFor falls back to the encoded form only when the raw URI
// clearly has userinfo before any path/query delimiter. EncodeMongoURI splits on
// the last '@' across the whole URI, so a credential-like '@' inside a path or
// query would otherwise be misread as a userinfo delimiter and leak the tail as
// a bogus host.
func safeMongoTargetFor(encodedURL, rawURL string) string {
	if safe := SafeMongoTarget(rawURL); safe != mongoTargetPlaceholder {
		return safe
	}
	_, rest, ok := strings.Cut(rawURL, "://")
	if !ok {
		return mongoTargetPlaceholder
	}
	at := strings.LastIndex(rest, "@")
	if at < 0 || strings.ContainsAny(rest[:at], "/?") {
		return mongoTargetPlaceholder
	}
	if safe := SafeMongoTarget(encodedURL); safe != mongoTargetPlaceholder {
		return safe
	}
	return mongoTargetPlaceholder
}

// SafeMongoTargetForURL accepts a possibly unescaped legacy MongoDB URI and
// returns only its validated host list (or a fixed placeholder).
func SafeMongoTargetForURL(rawURL string) string {
	if encoded, err := EncodeMongoURI(rawURL); err == nil {
		return safeMongoTargetFor(encoded, rawURL)
	}
	return SafeMongoTarget(rawURL)
}

func isStrictMongoHostList(hostPart string, srv bool) bool {
	if hostPart == "" {
		return false
	}
	if srv && strings.Contains(hostPart, ",") {
		return false
	}
	hosts := strings.Split(hostPart, ",")
	for _, host := range hosts {
		if !isStrictMongoHost(host, srv) {
			return false
		}
	}
	return true
}

func isStrictMongoHost(host string, srv bool) bool {
	if host == "" {
		return false
	}
	if strings.HasPrefix(host, "[") {
		if srv {
			return false
		}
		end := strings.Index(host, "]")
		if end <= 1 || net.ParseIP(host[1:end]) == nil {
			return false
		}
		rest := host[end+1:]
		if rest == "" {
			return true
		}
		if srv || !strings.HasPrefix(rest, ":") {
			return false
		}
		return isValidMongoPort(rest[1:])
	}
	hostName := host
	if idx := strings.LastIndex(host, ":"); idx >= 0 {
		if srv {
			return false
		}
		hostName = host[:idx]
		if !isValidMongoPort(host[idx+1:]) {
			return false
		}
	}
	if hostName == "" || len(hostName) > 253 {
		return false
	}
	for i := 0; i < len(hostName); i++ {
		c := hostName[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
			c == '.' || c == '-' || c == '_' {
			continue
		}
		return false
	}
	return true
}

func isValidMongoPort(port string) bool {
	if port == "" || len(port) > 5 {
		return false
	}
	for i := 0; i < len(port); i++ {
		if port[i] < '0' || port[i] > '9' {
			return false
		}
	}
	n, err := strconv.Atoi(port)
	return err == nil && n >= 1 && n <= 65535
}

// BlockMongoUrlPassword masks the userinfo password and private-key password
// query options in MongoDB URIs.
func BlockMongoUrlPassword(url, replace string) string {
	return blockMongoUrlQuerySecrets(blockMongoUrlUserPassword(url, replace), replace)
}

func blockMongoUrlUserPassword(url, replace string) string {
	colon := strings.Index(url, ":")
	if colon == -1 || colon == len(url)-1 {
		return url
	} else if url[colon+1] == '/' {
		// find the second '/'
		for colon++; colon < len(url); colon++ {
			if url[colon] == ':' {
				break
			}
		}

		if colon == len(url) {
			return url
		}
	}

	at := strings.LastIndex(url, "@")
	if at == -1 || at == len(url)-1 || at <= colon {
		return url
	}

	newUrl := make([]byte, 0, len(url))
	for i := 0; i < len(url); i++ {
		if i <= colon || i > at {
			newUrl = append(newUrl, byte(url[i]))
		} else if i == at {
			newUrl = append(newUrl, []byte(replace)...)
			newUrl = append(newUrl, byte(url[i]))
		}
	}
	return string(newUrl)
}

func blockMongoUrlQuerySecrets(url, replace string) string {
	queryStart := strings.Index(url, "?")
	if queryStart == -1 || queryStart == len(url)-1 {
		return url
	}
	head := url[:queryStart+1]
	query := url[queryStart+1:]
	suffix := ""
	if fragment := strings.Index(query, "#"); fragment >= 0 {
		suffix = query[fragment:]
		query = query[:fragment]
	}

	var b strings.Builder
	b.WriteString(head)
	for i := 0; i < len(query); {
		j := i
		for j < len(query) && query[j] != '&' && query[j] != ';' {
			j++
		}
		b.WriteString(blockMongoUrlQuerySegment(query[i:j], replace))
		if j < len(query) {
			b.WriteByte(query[j])
			j++
		}
		i = j
	}
	b.WriteString(suffix)
	return b.String()
}

func blockMongoUrlQuerySegment(segment, replace string) string {
	key, value, ok := strings.Cut(segment, "=")
	if !ok || value == "" {
		return segment
	}
	switch strings.ToLower(strings.TrimSpace(key)) {
	case "tlscertificatekeyfilepassword", "sslclientcertificatekeypassword":
		return key + "=" + replace
	}
	return segment
}
func DuplicateKey(err error) bool {
	return mongo.IsDuplicateKeyError(err)
}

// IsImmutableShardKeyError checks whether a write error is caused by
// modifying an immutable shard key field on a sharded collection.
//
// Detected patterns:
//   - WriteError code 66:  ImmutableField (MongoDB 4.0–4.4)
//   - WriteError code 31025: ShardKeyUpdateForbidden (MongoDB 5.0+:
//     "Shard key update is not allowed without specifying the full shard key")
//   - CommandError code 66 or 31025 (mongos wraps as command error)
//   - WriteException write-error code 66 or 31025 (single-write path, e.g.
//     SingleWriter's UpdateOne — not a BulkWriteException/CommandError)
//   - Message substring match for mongos "caused by" chains
//
// Distinct from the "Document shard key value updates that cause the doc
// to move shards must be sent with write batch of size 1" error, which is
// checked with executor.shardKeyUpdateErr (moveChunk batch-size constraint).
func IsImmutableShardKeyError(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()

	// Check BulkWriteException write-error codes
	if bulkErr, ok := err.(mongo.BulkWriteException); ok {
		for _, we := range bulkErr.WriteErrors {
			if we.Code == 66 || we.Code == 31025 {
				return true
			}
		}
	}

	// Check mongos CommandError code
	if cmdErr, ok := err.(mongo.CommandError); ok {
		if cmdErr.Code == 66 || cmdErr.Code == 31025 {
			return true
		}
	}

	// Check single-write WriteException code (UpdateOne/DeleteOne paths)
	if writeErr, ok := err.(mongo.WriteException); ok {
		for _, we := range writeErr.WriteErrors {
			if we.Code == 66 || we.Code == 31025 {
				return true
			}
		}
	}

	// Message substring match for mongos "caused by" chains
	patterns := []string{
		"immutable field",
		"was found to have been altered",
		"Shard key update is not allowed",
		"without specifying the full shard key",
	}
	for _, p := range patterns {
		if strings.Contains(msg, p) {
			return true
		}
	}
	return false
}

// HaveIdIndexKey return true if index key is just '_id'
func HaveIdIndexKey(obj bson.D) bool {
	for _, ele := range obj {
		if ele.Key != "key" {
			continue
		}

		keyValue, ok := ele.Value.(bson.D)
		if !ok {
			continue
		}
		if len(keyValue) > 1 {
			continue
		}

		for _, fieldEle := range keyValue {
			if fieldEle.Key == "_id" {
				return true
			}
		}
	}

	return false
}
