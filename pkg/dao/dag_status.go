package dao

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/binbinpeng123/blitz/pkg/client"
)

type DagStatus struct {
	ID               int64      `db:"id"`                 // '自增ID'
	DagID            string     `db:"dag_id"`             // 'dag id'
	Name             string     `db:"name"`               // 'dag名称'
	UserName         string     `db:"user_name"`          // '用户名'
	Phase            string     `db:"phase"`              // '状态'
	Reason           string     `db:"reason"`             // '停止原因'
	TaskCnt          int        `db:"task_cnt"`           // 'task数量'
	TaskExecutedCnt  int        `db:"task_executed_cnt"`  // '已执行的task数量'
	IsDeleted        int        `db:"is_deleted"`         // '0未删除,1删除'
	Archived         int        `db:"archived"`           // '1归档'
	RunningTime      *time.Time `db:"running_time"`       // '运行时间'
	FinishTime       *time.Time `db:"finish_time"`        // '完成时间'
	CreateTime       time.Time  `db:"create_time"`        // '创建时间'
	RetryRequestTime *time.Time `db:"retry_request_time"` // '记录retry请求的发起时间'
	UpdateTime       time.Time  `db:"update_time"`        // '更新时间'
	OU               string     `db:"ou"`                 // 'ou'
	// Priority DAG的优先级，当前仅支持urgent
	Priority string `db:"priority"`
	K8S      string `db:"k8s"`  // DAG所属的集群
	Unit     string `db:"unit"` // DAG所属的单元
}

func (d *DagStatus) Key() string {
	return "id"
}

func (d *DagStatus) TableName() string {
	return "dag_status"
}

// GetDagStatus fetches dag_status records based on condition.
func (conn *Dao) GetDagStatus(ctx context.Context, where map[string]interface{}) ([]*DagStatus, error) {
	where["is_deleted"] = 0
	sqlStr := OriginalSQL(where, "dag_status", 0, 0)
	data := make([]*DagStatus, 0)
	if err := conn.DB.SelectContext(ctx, &data, sqlStr); err != nil {
		return nil, err
	}
	return data, nil
}

type DagUpdateParams struct {
	Phase       string
	BeforePhase []string
	Where       map[string]interface{}
	Reason      string
	Archived    *int
	FinishTime  time.Time
	RunningTime time.Time
	// TaskExecutedCount 已执行的节点数量，用于数据统计
	TaskExecutedCount *int
}

func (conn *Dao) UpdateDagStatus(ctx context.Context, dagId, dagName string, data *DagUpdateParams) error {
	if data == nil {
		return nil
	}

	var sets []string
	var args []interface{}
	if data.Phase != "" {
		sets = append(sets, "phase = ?")
		args = append(args, data.Phase)
	}
	if data.Reason != "" {
		// 极限：中文3字符*80 < 255
		if len(data.Reason) > 80 {
			data.Reason = data.Reason[:80]
		}
		sets = append(sets, "reason = ?")
		args = append(args, data.Reason)
	}

	if data.Archived != nil {
		sets = append(sets, "archived = ?")
		args = append(args, data.Archived)
	}

	if !data.FinishTime.IsZero() {
		sets = append(sets, "finish_time = ?")
		args = append(args, data.FinishTime)
	}

	if !data.RunningTime.IsZero() {
		sets = append(sets, "running_time = ?")
		args = append(args, data.RunningTime)
	}
	if data.TaskExecutedCount != nil {
		sets = append(sets, "task_executed_cnt = ?")
		args = append(args, *data.TaskExecutedCount)
	}

	if len(sets) == 0 {
		return nil
	}

	sets = append(sets, "update_time = ?")
	args = append(args, time.Now())

	sql := "update dag_status set %s where is_deleted = false and dag_id = ? "
	args = append(args, dagId)

	if len(data.BeforePhase) != 0 {
		in := ""
		for i := 0; i < len(data.BeforePhase); i++ {
			in += "?"
			if i < len(data.BeforePhase)-1 {
				in += ","
			}
			args = append(args, data.BeforePhase[i])
		}

		sql += fmt.Sprintf("and phase in (%s)", in)
	}

	for k, v := range data.Where {
		key := strings.TrimSpace(k)

		// 先处理 is null / is not null（必须是 string）
		if s, ok := v.(string); ok {
			if strings.EqualFold(s, "is null") || strings.EqualFold(s, "is not null") {
				sql += fmt.Sprintf(" and %s %s", key, s)
				continue
			}
		}

		// 解析字段和操作符（从 key 中解析）
		op := "="
		field := key

		for _, candidate := range []string{">=", "<=", "<>", "!=", ">", "<"} {
			if strings.HasSuffix(key, " "+candidate) {
				field = strings.TrimSpace(strings.TrimSuffix(key, " "+candidate))
				op = candidate
				break
			}
		}

		sql += fmt.Sprintf(" and %s %s ?", field, op)
		args = append(args, v)
	}

	result, err := conn.DB.ExecContext(ctx, fmt.Sprintf(sql, strings.Join(sets, ",")), args...)
	if err != nil {
		return err
	}
	rows, _ := result.RowsAffected()
	if rows > 0 && err == nil && data.Phase != "" {
		status := client.KafkaStatus{
			Id:     dagId,
			Name:   dagName,
			Status: data.Phase,
			Reason: data.Reason,
		}
		go client.Produce(status, client.DagStatusTopic)
	}
	return err
}
