package utils

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/connstring"

	l "github.com/alibaba/MongoShake/v2/pkg/log"
)

// WriteConcernWTimeoutMs bounds how long a write command sent via
// Database.RunCommand waits for its top-level writeConcern. Zero omits the
// wtimeout field and leaves the server default in place.
var WriteConcernWTimeoutMs int

type sanitizedTargetError struct {
	msg string
	err error
}

func (e *sanitizedTargetError) Error() string { return e.msg }
func (e *sanitizedTargetError) Unwrap() error { return e.err }

func appendQuerySecrets(values []string, query string) []string {
	values = append(values, query)
	addValue := func(v string) {
		if v == "" {
			return
		}
		values = append(values, v)
		// authMechanismProperties uses "KEY:SECRET" and may carry several
		// comma/semicolon-separated tokens. Register each component so an error
		// echoing only the token is redacted.
		for _, part := range strings.FieldsFunc(v, func(r rune) bool {
			return r == ':' || r == ',' || r == ';'
		}) {
			if part != "" {
				values = append(values, part)
			}
		}
	}
	// Parse manually: the driver splits options on both '&' and ';', and
	// ParseQuery rejects the whole query on a single malformed escape even
	// though the rest of the values may still be echoed verbatim.
	for _, pair := range strings.FieldsFunc(query, func(r rune) bool {
		return r == '&' || r == ';'
	}) {
		_, rawVal, ok := strings.Cut(pair, "=")
		if !ok || rawVal == "" {
			continue
		}
		addValue(rawVal)
		if decoded, err := url.QueryUnescape(rawVal); err == nil && decoded != rawVal {
			addValue(decoded)
		}
	}
	return values
}

// sanitizeTargetError keeps driver diagnostics but replaces the raw target,
// userinfo and query values that may have been echoed into the message.
func sanitizeTargetError(err error, encodedURL, rawURL string) error {
	if err == nil {
		return nil
	}
	msg := err.Error()
	target := safeMongoTargetFor(encodedURL, rawURL)
	changed := false
	replace := func(old string) {
		if old != "" && strings.Contains(msg, old) {
			msg = strings.ReplaceAll(msg, old, target)
			changed = true
		}
	}
	replace(rawURL)
	replace(encodedURL)

	values := make([]string, 0, 12)
	for _, candidate := range []string{encodedURL, rawURL} {
		// Query values and userinfo must be extracted even when the authority is
		// malformed (url.Parse would reject it) or a query value contains an
		// invalid escape such as %zz (url.ParseQuery would reject the whole query).
		if _, query, ok := strings.Cut(candidate, "?"); ok && query != "" {
			values = appendQuerySecrets(values, query)
		}
		if _, rest, ok := strings.Cut(candidate, "://"); ok {
			authorityEnd := strings.IndexAny(rest, "/?#")
			authority := rest
			if authorityEnd >= 0 {
				authority = rest[:authorityEnd]
			}
			if at := strings.LastIndex(authority, "@"); at >= 0 {
				userInfo := authority[:at]
				values = append(values, userInfo)
				user, pass, hasPass := strings.Cut(userInfo, ":")
				if user != "" {
					values = append(values, user)
					if decoded, err := url.PathUnescape(user); err == nil && decoded != user {
						values = append(values, decoded)
					}
				}
				if hasPass && pass != "" {
					values = append(values, pass)
					if decoded, err := url.PathUnescape(pass); err == nil && decoded != pass {
						values = append(values, decoded)
					}
				}
			}
		}
	}
	for _, v := range values {
		if v == "" || !strings.Contains(msg, v) {
			continue
		}
		msg = strings.ReplaceAll(msg, v, "***")
		changed = true
	}
	if !changed {
		return err
	}
	return &sanitizedTargetError{msg: msg, err: err}
}

type MongoCommunityConn struct {
	Client  *mongo.Client
	URL     string
	safeURL string
	ctx     context.Context

	modifiersOnly atomic.Bool
}

// RequiresUpdateModifiers reports a known pre-4.2 writable target. When no
// writable server has been observed, keep the normal strict replay behavior.
func (conn *MongoCommunityConn) RequiresUpdateModifiers() bool {
	return conn.modifiersOnly.Load()
}

// Use the driver's handshake for this connection. Different replay workers
// can write to different clusters, and a new primary can change capabilities.
func (conn *MongoCommunityConn) observeTopology(e *event.TopologyDescriptionChangedEvent) {
	const updatePipelineWireVersion = 8 // MongoDB 4.2
	known := false
	for _, server := range e.NewDescription.Servers {
		switch server.Kind {
		case "Standalone", "RSPrimary", "Mongos":
			if server.MaxWireVersion == 0 {
				continue
			}
			known = true
			if server.MaxWireVersion < updatePipelineWireVersion {
				conn.modifiersOnly.Store(true)
				return
			}
		}
	}
	if known {
		conn.modifiersOnly.Store(false)
	}
}

func NewMongoCommunityConn(url string, connectMode string, timeout bool, readConcern,
	writeConcern string, sslRootFile string) (*MongoCommunityConn, error) {
	return NewMongoCommunityConnWithTLS(url, connectMode, timeout, readConcern, writeConcern,
		MongoTLSConfig{RootCAFile: sslRootFile})
}

func NewMongoCommunityConnWithTLS(url string, connectMode string, timeout bool, readConcern,
	writeConcern string, tlsConfig MongoTLSConfig) (*MongoCommunityConn, error) {
	return newMongoCommunityConnWithMonitorTLS(url, connectMode, timeout, readConcern, writeConcern,
		tlsConfig, nil)
}

// readConcernFor maps a concern level to a constructor. Driver v2 removes
// readconcern.New(Level(...)), so only named levels can be expressed.
func readConcernFor(level string) (*readconcern.ReadConcern, error) {
	switch level {
	case ReadWriteConcernDefault:
		return nil, nil
	case ReadWriteConcernLocal:
		return readconcern.Local(), nil
	case ReadWriteConcernMajority:
		return readconcern.Majority(), nil
	case ReadWriteConcernLinearizable:
		return readconcern.Linearizable(), nil
	case ReadWriteConcernAvailable:
		return readconcern.Available(), nil
	case "snapshot":
		return readconcern.Snapshot(), nil
	default:
		return nil, fmt.Errorf("unsupported read concern %q", level)
	}
}

// ApplyLegacySocketTimeout translates the URI socketTimeoutMS option into the
// v2 client operation timeout when timeoutMS is not explicitly set. Driver v2
// parses socketTimeoutMS but no longer applies it (removed with SetSocketTimeout).
func ApplyLegacySocketTimeout(clientOps *options.ClientOptions, encodedURL string) error {
	cs, parseErr := connstring.ParseAndValidate(encodedURL)
	if parseErr != nil {
		return &sanitizedTargetError{
			msg: fmt.Sprintf("invalid MongoDB URI options: %s", MongoURIValidationReason(parseErr)),
			err: parseErr,
		}
	}
	if clientOps.Timeout == nil && cs.SocketTimeoutSet && cs.SocketTimeout > 0 {
		clientOps.SetTimeout(cs.SocketTimeout)
	}
	return nil
}

func buildMongoClientOptions(encodedURL, connectMode string, timeout bool, readConcern,
	writeConcern string, tlsConfig MongoTLSConfig, monitor *event.CommandMonitor) (*options.ClientOptions, error) {
	workingURL, originalTLSEnabled, err := PrepareMongoTLS(encodedURL, tlsConfig)
	if err != nil {
		return nil, err
	}
	clientOps := options.Client().ApplyURI(workingURL)
	clientOps.SetMonitor(monitor)

	if err := ApplyMongoTLS(clientOps, originalTLSEnabled, tlsConfig); err != nil {
		return nil, err
	}

	// Driver v2 decodes EVERY nested document as bson.D, while v1 propagated the
	// destination container's type (bson.M -> nested bson.M, bson.D -> nested
	// bson.D). Production code asserts on that nesting for driver-decoded
	// documents (ckpt's anchor guard reads listCollections/listIndexes, quorum
	// reads currentOp). The client registry covers SingleResult.Decode and
	// Cursor.Decode/All; it does NOT affect package-level bson.Unmarshal, which
	// UnmarshalBSON/UnmarshalExtJSON handle separately. Both are needed (#948).
	clientOps.SetRegistry(V1DecodeRegistry())

	// Driver v2 parses socketTimeoutMS but no longer applies it (removed with
	// SetSocketTimeout). Translate it to the client operation timeout so URIs
	// that relied on a bounded socket read/write keep timing out; an explicit
	// timeoutMS takes precedence.
	if err := ApplyLegacySocketTimeout(clientOps, workingURL); err != nil {
		return nil, err
	}

	// read concern
	rc, err := readConcernFor(readConcern)
	if err != nil {
		return nil, err
	}
	if rc != nil {
		clientOps.SetReadConcern(rc)
	}

	// write concern
	if writeConcern == ReadWriteConcernMajority {
		clientOps.SetWriteConcern(writeconcern.Majority())
	}

	// read pref
	readPreference := readpref.Primary()
	switch connectMode {
	case VarMongoConnectModePrimary:
		readPreference = readpref.Primary()
	case VarMongoConnectModeSecondaryPreferred:
		readPreference = readpref.SecondaryPreferred()
	case VarMongoConnectModeStandalone:
		clientOps.SetDirect(true)
		readPreference = readpref.Nearest()
	case VarMongoConnectModeNearset:
		readPreference = readpref.Nearest()
	default:
		readPreference = readpref.Primary()
	}
	clientOps.SetReadPreference(readPreference)

	// set timeout
	if !timeout {
		clientOps.SetConnectTimeout(0)
	} else {
		clientOps.SetConnectTimeout(20 * time.Minute)
	}

	return clientOps, nil
}

func newMongoCommunityConnWithMonitor(url string, connectMode string, timeout bool, readConcern,
	writeConcern string, sslRootFile string, monitor *event.CommandMonitor) (*MongoCommunityConn, error) {
	return newMongoCommunityConnWithMonitorTLS(url, connectMode, timeout, readConcern, writeConcern,
		MongoTLSConfig{RootCAFile: sslRootFile}, monitor)
}

func newMongoCommunityConnWithMonitorTLS(url string, connectMode string, timeout bool, readConcern,
	writeConcern string, tlsConfig MongoTLSConfig, monitor *event.CommandMonitor) (*MongoCommunityConn, error) {

	// URL encoding at first
	encodedURL, err := EncodeMongoURI(url)
	if err != nil {
		return nil, fmt.Errorf("failed to encode MongoDB URL: %v", err)
	}

	safeTarget := safeMongoTargetFor(encodedURL, url)
	clientOps, err := buildMongoClientOptions(encodedURL, connectMode, timeout, readConcern,
		writeConcern, tlsConfig, monitor)
	if err != nil {
		return nil, err
	}
	conn := &MongoCommunityConn{URL: url}
	clientOps.SetServerMonitor(&event.ServerMonitor{TopologyDescriptionChanged: conn.observeTopology})
	//clientOps := options.Client().ApplyURI(url)

	//clientOps.SetMaxConnIdleTime(1 * time.Hour)

	// create default context
	ctx := context.Background()

	// connect
	client, err := mongo.Connect(clientOps)
	if err != nil {
		return nil, fmt.Errorf("connect to %s failed: %w", safeTarget,
			sanitizeTargetError(err, encodedURL, url))
	}

	// ping
	if err = client.Ping(ctx, clientOps.ReadPreference); err != nil {
		disconnect(client)
		return nil, fmt.Errorf("ping to %s failed: %w\n"+
			"If mongo server is standalone(single node) or conn address is different with mongo server address"+
			" try a standalone mode by mongodb://ip:port/admin?directConnection=true",
			safeTarget, sanitizeTargetError(err, encodedURL, url))
	}

	l.Logger.Infof("New session to %s successfully", safeTarget)
	conn.Client, conn.ctx, conn.safeURL = client, ctx, safeTarget
	return conn, nil
}

func (conn *MongoCommunityConn) Close() {
	target := conn.safeURL
	if target == "" {
		target = SafeMongoTarget(conn.URL)
	}
	l.Logger.Infof("Close client with %s", target)
	disconnect(conn.Client)
}

// disconnect bounds Disconnect so endSessions against a dead topology cannot block forever.
func disconnect(client *mongo.Client) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = client.Disconnect(ctx)
}

func (conn *MongoCommunityConn) IsGood() bool {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := conn.Client.Ping(ctx, nil); err != nil {
		return false
	}

	return true
}

func (conn *MongoCommunityConn) HasOplogNs(queryCondition bson.M) bool {
	if ns, err := conn.Client.Database("local").ListCollectionNames(nil, queryCondition); err == nil {
		for _, table := range ns {
			if table == OplogNS {
				return true
			}
		}
	}

	return false
}

func (conn *MongoCommunityConn) AcquireReplicaSetName() string {

	res, err := conn.Client.Database("admin").
		RunCommand(conn.ctx, bson.D{{"replSetGetStatus", 1}}).Raw()
	if err != nil {
		l.Logger.Warnf("Replica set name not found in system.replset: %v", err)
		return ""
	}

	id, ok := res.Lookup("set").StringValueOK()
	if !ok {
		l.Logger.Warnf("Replica set name not found, is empty")
		return ""
	}

	return id
}

func (conn *MongoCommunityConn) HasUniqueIndex(queryCondition bson.M) bool {
	nsList, err := conn.ListUniqueIndexNamespaces(queryCondition)
	if err != nil {
		l.Logger.Errorf("list unique index namespaces failed: %v", err)
		return false
	}
	return len(nsList) != 0
}

// ListUniqueIndexNamespaces returns the namespaces whose indexes constrain more
// than _id: the index is unique and its leading key field is not _id. It is the
// "auto" shard key input, so an unreadable namespace is reported as an error
// instead of being silently treated as safe.
func (conn *MongoCommunityConn) ListUniqueIndexNamespaces(queryCondition bson.M) ([]string, error) {
	checkNs := make([]NS, 0, 128)
	databases, err := conn.Client.ListDatabaseNames(nil, bson.M{})
	if err != nil {
		return nil, fmt.Errorf("list databases: %v", err)
	}

	for _, db := range databases {
		if db == "admin" || db == "local" || db == "config" {
			continue
		}
		collections, err := conn.Client.Database(db).ListCollectionNames(nil, queryCondition)
		if err != nil {
			return nil, fmt.Errorf("list collections of db[%s]: %v", db, err)
		}
		for _, collection := range collections {
			if collection != "system.profile" {
				checkNs = append(checkNs, NS{Database: db, Collection: collection})
			}
		}
	}
	l.Logger.Infof("ListUniqueIndexNamespaces checkNs:%v", checkNs)

	nsList := make([]string, 0, len(checkNs))
	for _, ns := range checkNs {
		unique, err := conn.hasUniqueIndexBesidesID(ns.Database, ns.Collection)
		if err != nil {
			return nil, err
		}
		if unique {
			l.Logger.Infof("Found unique index besides _id on %s.%s in auto shard mode",
				ns.Database, ns.Collection)
			nsList = append(nsList, ns.Database+"."+ns.Collection)
		}
	}

	sort.Strings(nsList)
	return nsList, nil
}

// hasUniqueIndexBesidesID reports whether the collection carries a unique index
// that _id based dispatch cannot honour. A unique index led by _id adds no
// constraint beyond the primary key, so it is ignored. A collection dropped
// while the scan runs is reported as not constraining: it cannot receive more
// oplogs.
func (conn *MongoCommunityConn) hasUniqueIndexBesidesID(db, collection string) (bool, error) {
	cursor, err := conn.Client.Database(db).Collection(collection).Indexes().List(nil)
	if err != nil {
		if isIndexScanSkipError(err) {
			return false, nil
		}
		return false, fmt.Errorf("list indexes of %s.%s: %v", db, collection, err)
	}
	defer cursor.Close(nil)

	for cursor.Next(nil) {
		uniqueValue, err := cursor.Current.LookupErr("unique")
		if err != nil {
			continue
		}
		if unique, ok := uniqueValue.BooleanOK(); !ok || !unique {
			continue
		}
		keyValue, err := cursor.Current.LookupErr("key")
		if err != nil {
			continue
		}
		key, ok := keyValue.DocumentOK()
		if !ok {
			continue
		}
		leading, err := key.IndexErr(0)
		if err != nil || leading.Key() == "_id" {
			continue
		}
		return true, nil
	}

	if err := cursor.Err(); err != nil {
		if isIndexScanSkipError(err) {
			return false, nil
		}
		return false, fmt.Errorf("iterate indexes of %s.%s: %v", db, collection, err)
	}
	return false, nil
}

// isIndexScanSkipError reports the errors that mean the collection cannot carry
// a unique index the dispatch has to honour: it was dropped between
// listCollections and listIndexes (NamespaceNotFound), or the caller did not
// exclude views and it is one (CommandNotSupportedOnView).
func isIndexScanSkipError(err error) bool {
	var commandErr mongo.CommandError
	if errors.As(err, &commandErr) {
		return commandErr.Code == 26 || commandErr.Code == 166
	}
	return false
}

func (conn *MongoCommunityConn) CurrentDate() bson.Timestamp {

	res, _ := conn.Client.Database("admin").
		RunCommand(conn.ctx, bson.D{{"replSetGetStatus", 1}}).Raw()

	t, i, ok := res.Lookup("operationTime").TimestampOK()
	if !ok {
		l.Logger.Warnf("Replica set operationTime not found, res[%v]", res)
		return bson.Timestamp{T: uint32(time.Now().Unix()), I: 0}
	}

	return bson.Timestamp{T: t, I: i}
}

func (conn *MongoCommunityConn) IsTimeSeriesCollection(dbName string, collName string) bool {
	res, _ := conn.Client.Database(dbName).
		RunCommand(conn.ctx, bson.D{{"collStats", collName}}).Raw()

	_, timeseries := res.Lookup("timeseries").DocumentOK()

	return timeseries
}

// EncodeMongoURI encodes MongoDB URIs, mainly performing URL encoding on the password part.
// expected to handle the following URI:
// 1) normal one: "mongodb://user:password@localhost:27017/admin"
// 2) with special chars: "mongodb://root:~!@#$^&*()_-=@localhost:27017/admin"
// 3) without path: "mongodb://user:password@localhost:27017"
// 4) auth disabled: "mongodb://localhost:27017"
func EncodeMongoURI(uri string) (string, error) {
	// split scheme and rest
	parts := strings.SplitN(uri, ":", 2)
	if len(parts) != 2 || !strings.HasPrefix(parts[1], "//") {
		return "", fmt.Errorf("invalid URI scheme")
	}
	scheme := parts[0]
	if scheme != "mongodb" {
		return "", fmt.Errorf("unsupported scheme: %s", scheme)
	}
	rest := parts[1][2:] // remove "//"

	// split user:pwd and hosts
	atIndex := strings.LastIndex(rest, "@")
	if atIndex == -1 { // could be no-auth, do nothing
		//return "", fmt.Errorf("missing '@' in URI")
		return uri, nil
	}
	userInfoPart := rest[:atIndex]
	afterUserInfo := rest[atIndex+1:]

	// split user and password
	userPassParts := strings.SplitN(userInfoPart, ":", 2)
	if len(userPassParts) != 2 {
		return "", fmt.Errorf("missing ':' in username:password")
	}
	username := userPassParts[0]
	password := userPassParts[1]
	if username == "" || password == "" {
		return "", fmt.Errorf("missing username or password in username:password")
	}

	// split query string, then hosts and path
	afterUserInfo, rawQuery, _ := strings.Cut(afterUserInfo, "?")
	hostPathParts := strings.SplitN(afterUserInfo, "/", 2)
	host := hostPathParts[0]
	var path string
	if len(hostPathParts) > 1 {
		path = "/" + hostPathParts[1]
	} else {
		path = ""
	}

	// generate URL
	u := &url.URL{
		Scheme:   scheme,
		User:     url.UserPassword(username, password),
		Host:     host,
		Path:     path,
		RawQuery: rawQuery,
	}

	return u.String(), nil
}

// DisableRetryWrites forces retryWrites=false on a MongoDB URI unless the caller
// already picked a value. The driver enables retryable writes by default, and
// Amazon DocumentDB rejects them before engine 8.0.2 with code 301 (#1041).
func DisableRetryWrites(uri string) string {
	// Only the part after the scheme is inspected: userinfo may itself contain
	// '@', '/' or '?', and it ends at the last '@'.
	rest := uri
	if i := strings.Index(uri, "://"); i >= 0 {
		rest = uri[i+3:]
	}
	authority := rest
	if at := strings.LastIndex(rest, "@"); at >= 0 {
		authority = rest[at+1:]
	}

	if q := strings.Index(authority, "?"); q >= 0 {
		query := authority[q+1:]
		for _, kv := range strings.Split(query, "&") {
			key, _, _ := strings.Cut(kv, "=")
			if strings.EqualFold(strings.TrimSpace(key), "retryWrites") {
				return uri
			}
		}
		if query == "" {
			return uri + "retryWrites=false"
		}
		return uri + "&retryWrites=false"
	}

	// The driver requires a '/' between the hosts and the query string, so a bare
	// "mongodb://host:port" needs one inserted or it fails to parse.
	if !strings.Contains(authority, "/") {
		return uri + "/?retryWrites=false"
	}
	return uri + "?retryWrites=false"
}
