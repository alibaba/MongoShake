package coordinator

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"

	conf "github.com/alibaba/MongoShake/v2/collector/configure"
	utils "github.com/alibaba/MongoShake/v2/common"
	l "github.com/alibaba/MongoShake/v2/pkg/log"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

const (
	NameCheckUniqueIndexExistsJob = "CheckIndexExistsJob"
)

var (
	extraJobList = make(map[int][]extraJob)
	lock         sync.Mutex
)

type extraJob interface {
	Name() string
	Run()
}

func AddExtraJob(name string, interval int, input ...interface{}) {
	l.Logger.Infof("start run extra job[%v] with interval[%v]", name, interval)

	lock.Lock()
	defer lock.Unlock()

	switch name {
	case NameCheckUniqueIndexExistsJob:
		collections := input[0].([]string)
		urls := input[1].([]*utils.MongoSource)
		extraJobList[interval] = append(extraJobList[interval], NewCheckUniqueIndexExistsJob(interval, collections, urls))
	}
}

func RunExtraJob(RealSourceIncrSync []*utils.MongoSource) error {
	if len(conf.Options.IncrSyncShardByObjectIdWhiteList) != 0 {
		AddExtraJob(NameCheckUniqueIndexExistsJob, 10, conf.Options.IncrSyncShardByObjectIdWhiteList, RealSourceIncrSync)
	}

	for _, jobList := range extraJobList {
		for _, job := range jobList {
			go job.Run()
		}
	}
	return nil
}

type CheckUniqueIndexExistsJob struct {
	interval    int
	collections []string
	urls        []*utils.MongoSource
}

func NewCheckUniqueIndexExistsJob(interval int, collections []string, urls []*utils.MongoSource) *CheckUniqueIndexExistsJob {
	return &CheckUniqueIndexExistsJob{
		interval:    interval,
		collections: collections,
		urls:        urls,
	}
}

func (cui *CheckUniqueIndexExistsJob) Name() string {
	return NameCheckUniqueIndexExistsJob
}

func (cui *CheckUniqueIndexExistsJob) innerRun() error {
	conns := make([]*utils.MongoCommunityConn, len(cui.urls))
	defer func() {
		for _, conn := range conns {
			if conn != nil {
				conn.Close()
			}
		}
	}()

	for i, source := range cui.urls {
		if source == nil {
			return errors.New(formatExtraJobConnectError(cui.Name(), source, errors.New("nil source")))
		}
		conn, err := utils.NewMongoCommunityConnWithTLS(source.URL, utils.VarMongoConnectModeSecondaryPreferred, true,
			utils.ReadWriteConcernMajority, utils.ReadWriteConcernDefault, conf.Options.SourceTLSConfig())
		if err != nil {
			// Run() treats any error as fatal, which is the point: this job only exists
			// to abort a shard_by_object_id configuration that a unique index makes
			// unsafe. Returning nil here would leave the guard silently disabled for
			// the rest of the run.
			return errors.New(formatExtraJobConnectError(cui.Name(), source, err))
		}
		conns[i] = conn
	}

	// parse collection to ns
	nsList := make([]utils.NS, 0, len(cui.collections))
	for _, c := range cui.collections {
		nsList = append(nsList, utils.NewNS(c))
	}

	ticker := time.NewTicker(time.Duration(cui.interval) * time.Second)
	defer ticker.Stop()
	for range ticker.C {
		l.Logger.Debugf("extra job[%s] check", cui.Name())
		if err := cui.checkOnce(conns, nsList); err != nil {
			return err
		}
	}

	return nil
}

// checkOnce makes a single pass over every source and namespace and returns as soon as
// it finds a unique index other than _id. Separating one pass from the polling loop is
// what lets a caller check once and return instead of entering a loop that only exits
// when the index it is looking for turns up.
func (cui *CheckUniqueIndexExistsJob) checkOnce(conns []*utils.MongoCommunityConn, nsList []utils.NS) error {
	for i, source := range cui.urls {
		for _, ns := range nsList {
			l.Logger.Debugf("extra job[%s] check[%v]", cui.Name(), ns)
			ctx := context.Background()
			cursor, err := conns[i].Client.Database(ns.Database).Collection(ns.Collection).
				Indexes().List(ctx)
			if err != nil {
				// The guard must not continue with shard_by_object_id concurrency
				// when index verification could not run; missing collections still
				// yield an empty cursor from the driver, not an error.
				return extraJobIndexError(cui.Name(), source, ns, err)
			}
			for cursor.Next(ctx) {
				nameVal, nErr := cursor.Current.LookupErr("name")
				uniqueVal, uErr := cursor.Current.LookupErr("unique")
				if nErr != nil || uErr != nil {
					continue
				}

				nameStr, nameOk := nameVal.StringValueOK()
				uniqueBool, uniqueOk := uniqueVal.BooleanOK()
				if nameOk && uniqueOk && uniqueBool &&
					!strings.HasPrefix(nameStr, "_id") {
					_ = cursor.Close(ctx)
					return fmt.Errorf("extra job[%s] with source[%v] query "+
						"collection[%s - %s] find unique[%v]", cui.Name(),
						extraJobSourceIdentifier(source),
						ns.Database, ns.Collection, cursor.Current)
				}
			}
			if err := cursor.Err(); err != nil {
				_ = cursor.Close(ctx)
				return extraJobIndexError(cui.Name(), source, ns, err)
			}
			_ = cursor.Close(ctx)
		}
	}

	return nil
}

func extraJobIndexError(jobName string, source *utils.MongoSource, ns utils.NS, err error) error {
	return fmt.Errorf("extra job[%s] list indexes source[%s] collection[%s - %s] failed: %s",
		jobName, extraJobSourceIdentifier(source), ns.Database, ns.Collection,
		extraJobConnectErrorKind(err))
}

func (cui *CheckUniqueIndexExistsJob) Run() {
	var err error
	err = cui.innerRun()
	if err != nil {
		l.Logger.Panicf("%v", err)
	}
}

// extraJobSourceIdentifier names a source without exposing its credentials or query
// options. A configured replica-set name is preferred because operators can correlate
// it with their topology; otherwise only the validated host list is reported.
func extraJobSourceIdentifier(source *utils.MongoSource) string {
	if source == nil {
		return "<mongo-source>"
	}
	if name := strings.TrimSpace(source.ReplicaName); name != "" {
		return name
	}
	return utils.SafeMongoTargetForURL(source.URL)
}

// extraJobConnectErrorKind reports only the error category so driver details that may
// echo a URI or query secrets never reach logs or returned errors.
func extraJobConnectErrorKind(err error) string {
	if err == nil {
		return "unknown"
	}
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	}
	var cmdErr mongo.CommandError
	if errors.As(err, &cmdErr) {
		return fmt.Sprintf("CommandError code=%d name=%s", cmdErr.Code, cmdErr.Name)
	}
	var serverErr mongo.ServerError
	if errors.As(err, &serverErr) {
		return "ServerError"
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return "network error"
	}
	return fmt.Sprintf("%T", err)
}

func formatExtraJobConnectError(jobName string, source *utils.MongoSource, err error) string {
	return fmt.Sprintf("extra job[%s] connect source[%s] failed: %s",
		jobName, extraJobSourceIdentifier(source), extraJobConnectErrorKind(err))
}
