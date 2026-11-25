package dao

import (
	"context"
	"time"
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
	if err := conn.DB.SelectContext(ctx, &data, sqlStr, where); err != nil {
		return nil, err
	}
	return data, nil
}
