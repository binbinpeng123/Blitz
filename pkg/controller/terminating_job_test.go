package controller

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"k8s.io/client-go/util/workqueue"
)

// 注意：GetJobStatus 未使用 selected 参数，实际始终 select *。
const terminatingJobSelectSQL = `select * from job_status|` +
	`phase = "Terminating"|k8s = "c1"|id > %d|order by id asc|limit 2000 offset 0|` +
	`is_deleted = 0|last_record = 0`

type terminatingJobRow struct {
	ID        int64
	Namespace string
	JobID     string
}

func terminatingJobRows(rows ...terminatingJobRow) *sqlmock.Rows {
	r := sqlmock.NewRows([]string{"id", "namespace", "job_id"})
	for _, row := range rows {
		r.AddRow(row.ID, row.Namespace, row.JobID)
	}
	return r
}

func newTerminatingController(t *testing.T) (*Controller, sqlmock.Sqlmock, workqueue.DelayingInterface) {
	t.Helper()
	db, mock := newMockDao(t)
	q := workqueue.NewNamedDelayingQueue("job-terminating")
	t.Cleanup(q.ShutDown)
	return &Controller{db: db, k8s: "c1", jobTerminatingQueue: q}, mock, q
}

func drainQueue(q workqueue.DelayingInterface) []string {
	var got []string
	for q.Len() > 0 {
		item, shutdown := q.Get()
		if shutdown {
			break
		}
		got = append(got, item.(string))
		q.Done(item)
	}
	return got
}

func TestProcessTerminationJobs(t *testing.T) {
	t.Run("no jobs leaves queue empty", func(t *testing.T) {
		ctrl, mock, q := newTerminatingController(t)
		mock.ExpectQuery(fmt.Sprintf(terminatingJobSelectSQL, 0)).WillReturnRows(terminatingJobRows())

		ctrl.processTerminationJobs(context.Background())

		if q.Len() != 0 {
			t.Fatalf("queue len = %d, want 0", q.Len())
		}
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Fatalf("unmet expectations: %v", err)
		}
	})

	t.Run("adds namespace/job_id keys", func(t *testing.T) {
		ctrl, mock, q := newTerminatingController(t)
		mock.ExpectQuery(fmt.Sprintf(terminatingJobSelectSQL, 0)).WillReturnRows(terminatingJobRows(
			terminatingJobRow{ID: 1, Namespace: "ns-a", JobID: "job-1"},
			terminatingJobRow{ID: 2, Namespace: "ns-b", JobID: "job-2"},
		))

		ctrl.processTerminationJobs(context.Background())

		got := drainQueue(q)
		want := []string{"ns-a/job-1", "ns-b/job-2"}
		if len(got) != len(want) {
			t.Fatalf("queue items = %v, want %v", got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("queue item[%d] = %q, want %q", i, got[i], want[i])
			}
		}
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Fatalf("unmet expectations: %v", err)
		}
	})

	t.Run("paginates by last id", func(t *testing.T) {
		ctrl, mock, q := newTerminatingController(t)

		firstPage := make([]terminatingJobRow, 2000)
		for i := range firstPage {
			firstPage[i] = terminatingJobRow{ID: int64(i + 1), Namespace: "ns", JobID: fmt.Sprintf("job-%d", i+1)}
		}
		mock.ExpectQuery(fmt.Sprintf(terminatingJobSelectSQL, 0)).WillReturnRows(terminatingJobRows(firstPage...))
		mock.ExpectQuery(fmt.Sprintf(terminatingJobSelectSQL, 2000)).WillReturnRows(terminatingJobRows(
			terminatingJobRow{ID: 2001, Namespace: "ns", JobID: "job-last"},
		))

		ctrl.processTerminationJobs(context.Background())

		if q.Len() != 2001 {
			t.Fatalf("queue len = %d, want 2001", q.Len())
		}
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Fatalf("unmet expectations: %v", err)
		}
	})

	t.Run("query error stops scan", func(t *testing.T) {
		ctrl, mock, q := newTerminatingController(t)
		mock.ExpectQuery("select * from job_status").WillReturnError(errors.New("db down"))

		ctrl.processTerminationJobs(context.Background())

		if q.Len() != 0 {
			t.Fatalf("queue len = %d, want 0", q.Len())
		}
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Fatalf("unmet expectations: %v", err)
		}
	})
}