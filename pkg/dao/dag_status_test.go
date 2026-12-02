package dao

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/binbinpeng123/blitz/pkg"
)

func TestGetDagStatus(t *testing.T) {
	t.Run("query rows and inject soft delete filter", func(t *testing.T) {
		db, mock := newMockDB(t)
		// 回归：where 条件由 OriginalSQL 内联，不能再作为 SQL 参数传入。
		mock.ExpectQuery("select * from dag_status where|dag_id = \"dag-1\"|is_deleted = 0").
			WillReturnRows(sqlmock.NewRows([]string{"id", "dag_id", "name", "phase", "is_deleted"}).
				AddRow(1, "dag-1", "dag", pkg.JobPhaseRunning, 0))

		where := map[string]interface{}{"dag_id": "dag-1"}
		dao := &Dao{DB: db}
		dags, err := dao.GetDagStatus(context.Background(), where)
		if err != nil {
			t.Fatalf("GetDagStatus: %v", err)
		}
		if len(dags) != 1 || dags[0].DagID != "dag-1" || dags[0].Phase != pkg.JobPhaseRunning {
			t.Fatalf("unexpected dags: %+v", dags)
		}
		if where["is_deleted"] != 0 {
			t.Fatalf("is_deleted not injected: %+v", where)
		}
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Fatalf("unmet expectations: %v", err)
		}
	})

	t.Run("query error", func(t *testing.T) {
		db, mock := newMockDB(t)
		mock.ExpectQuery("select * from dag_status").WillReturnError(errors.New("db down"))

		dao := &Dao{DB: db}
		if _, err := dao.GetDagStatus(context.Background(), map[string]interface{}{"dag_id": "dag-1"}); err == nil {
			t.Fatal("expected error, got nil")
		}
	})
}

func TestUpdateDagStatusNilOrNoop(t *testing.T) {
	dao := &Dao{}

	if err := dao.UpdateDagStatus(context.Background(), "dag-1", "dag", nil); err != nil {
		t.Fatalf("UpdateDagStatus(nil) = %v, want nil", err)
	}

	// 没有任何可更新字段时不应该发起 SQL。
	if err := dao.UpdateDagStatus(context.Background(), "dag-1", "dag", &DagUpdateParams{}); err != nil {
		t.Fatalf("UpdateDagStatus(empty) = %v, want nil", err)
	}
}

func TestUpdateDagStatusFields(t *testing.T) {
	db, mock := newMockDB(t)
	dao := &Dao{DB: db}

	finishTime := time.Now().Add(-time.Minute).Truncate(time.Second)
	runningTime := time.Now().Add(-time.Hour).Truncate(time.Second)
	archived := pkg.WorkflowArchived
	taskExecuted := 7

	mock.ExpectExec("update dag_status set|phase = ?|archived = ?|finish_time = ?|running_time = ?|task_executed_cnt = ?|update_time = ?|where is_deleted = false and dag_id = ?").
		WithArgs(pkg.JobPhaseRunning, archived, finishTime, runningTime, taskExecuted, sqlmock.AnyArg(), "dag-1").
		WillReturnResult(sqlmock.NewResult(0, 0))

	data := &DagUpdateParams{
		Phase:             pkg.JobPhaseRunning,
		Archived:          &archived,
		FinishTime:        finishTime,
		RunningTime:       runningTime,
		TaskExecutedCount: &taskExecuted,
	}
	if err := dao.UpdateDagStatus(context.Background(), "dag-1", "dag", data); err != nil {
		t.Fatalf("UpdateDagStatus: %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestUpdateDagStatusReasonTruncated(t *testing.T) {
	db, mock := newMockDB(t)
	dao := &Dao{DB: db}

	longReason := strings.Repeat("a", 100)
	mock.ExpectExec("update dag_status set|reason = ?|where is_deleted = false and dag_id = ?").
		WithArgs(strings.Repeat("a", 80), sqlmock.AnyArg(), "dag-1").
		WillReturnResult(sqlmock.NewResult(0, 0))

	data := &DagUpdateParams{Reason: longReason}
	if err := dao.UpdateDagStatus(context.Background(), "dag-1", "dag", data); err != nil {
		t.Fatalf("UpdateDagStatus: %v", err)
	}
	if len(data.Reason) != 80 {
		t.Fatalf("Reason length = %d, want 80", len(data.Reason))
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestUpdateDagStatusBeforePhase(t *testing.T) {
	db, mock := newMockDB(t)
	dao := &Dao{DB: db}

	mock.ExpectExec("update dag_status set|phase = ?|where is_deleted = false and dag_id = ?|and phase in (?,?)").
		WithArgs(pkg.JobPhaseRunning, sqlmock.AnyArg(), "dag-1", pkg.JobPhaseQueuing, pkg.JobPhasePending).
		WillReturnResult(sqlmock.NewResult(0, 0))

	data := &DagUpdateParams{
		Phase:       pkg.JobPhaseRunning,
		BeforePhase: []string{pkg.JobPhaseQueuing, pkg.JobPhasePending},
	}
	if err := dao.UpdateDagStatus(context.Background(), "dag-1", "dag", data); err != nil {
		t.Fatalf("UpdateDagStatus: %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestUpdateDagStatusWhereConditions(t *testing.T) {
	t.Run("is null has no placeholder", func(t *testing.T) {
		db, mock := newMockDB(t)
		dao := &Dao{DB: db}

		mock.ExpectExec("update dag_status set|phase = ?|where is_deleted = false and dag_id = ?|and running_time is null").
			WithArgs(pkg.JobPhaseRunning, sqlmock.AnyArg(), "dag-1").
			WillReturnResult(sqlmock.NewResult(0, 0))

		data := &DagUpdateParams{
			Phase: pkg.JobPhaseRunning,
			Where: map[string]interface{}{"running_time": "is null"},
		}
		if err := dao.UpdateDagStatus(context.Background(), "dag-1", "dag", data); err != nil {
			t.Fatalf("UpdateDagStatus: %v", err)
		}
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Fatalf("unmet expectations: %v", err)
		}
	})

	t.Run("is not null has no placeholder", func(t *testing.T) {
		db, mock := newMockDB(t)
		dao := &Dao{DB: db}

		mock.ExpectExec("where is_deleted = false and dag_id = ?|and finish_time is not null").
			WithArgs(pkg.JobPhaseRunning, sqlmock.AnyArg(), "dag-1").
			WillReturnResult(sqlmock.NewResult(0, 0))

		data := &DagUpdateParams{
			Phase: pkg.JobPhaseRunning,
			Where: map[string]interface{}{"finish_time": "is not null"},
		}
		if err := dao.UpdateDagStatus(context.Background(), "dag-1", "dag", data); err != nil {
			t.Fatalf("UpdateDagStatus: %v", err)
		}
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Fatalf("unmet expectations: %v", err)
		}
	})

	t.Run("operator suffix is parsed from key", func(t *testing.T) {
		db, mock := newMockDB(t)
		dao := &Dao{DB: db}

		mock.ExpectExec("where is_deleted = false and dag_id = ?|and task_cnt > ?").
			WithArgs(pkg.JobPhaseRunning, sqlmock.AnyArg(), "dag-1", 1).
			WillReturnResult(sqlmock.NewResult(0, 0))

		data := &DagUpdateParams{
			Phase: pkg.JobPhaseRunning,
			Where: map[string]interface{}{"task_cnt >": 1},
		}
		if err := dao.UpdateDagStatus(context.Background(), "dag-1", "dag", data); err != nil {
			t.Fatalf("UpdateDagStatus: %v", err)
		}
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Fatalf("unmet expectations: %v", err)
		}
	})
}

func TestUpdateDagStatusExecError(t *testing.T) {
	db, mock := newMockDB(t)
	dao := &Dao{DB: db}

	mock.ExpectExec("update dag_status set").WillReturnError(errors.New("db down"))

	err := dao.UpdateDagStatus(context.Background(), "dag-1", "dag", &DagUpdateParams{Phase: pkg.JobPhaseFailed})
	if err == nil {
		t.Fatal("UpdateDagStatus() = nil, want error")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}
