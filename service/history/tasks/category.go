package tasks

import (
	"fmt"
	"strconv"
)

type (
	Category struct {
		id    int
		cType CategoryType
		name  string
	}

	CategoryType int
)

// WARNING: These IDS are persisted in the database. Do not change them.
/*
转移任务 (Transfer)：处理工作流执行的跨服务通信，如启动活动、触发子工作流等
定时器任务 (Timer)：处理基于时间的事件，如工作流超时、活动定时器等
复制任务 (Replication)：处理跨集群数据复制，确保多数据中心部署的一致性
可见性任务 (Visibility)：更新搜索索引和工作流列表
归档任务 (Archival)：处理历史事件的归档
内存定时器 (MemoryTimer)：处理短期内存中的定时器
出站任务 (Outbound)：处理出站通信请求
*/
const (
	CategoryIDTransfer    = 1
	CategoryIDTimer       = 2
	CategoryIDReplication = 3
	CategoryIDVisibility  = 4
	CategoryIDArchival    = 5
	CategoryIDMemoryTimer = 6
	CategoryIDOutbound    = 7
)

/*
即时任务 (Immediate)：需要立即处理
计划任务 (Scheduled)：在将来某个时间点处理
*/
const (
	_ CategoryType = iota // Reserved for unknown type
	CategoryTypeImmediate
	CategoryTypeScheduled
)

const (
	categoryNameTransfer    = "transfer"
	categoryNameTimer       = "timer"
	categoryNameReplication = "replication"
	categoryNameVisibility  = "visibility"
	categoryNameArchival    = "archival"
	categoryNameMemoryTimer = "memory-timer"
	categoryNameOutbound    = "outbound"
)

var (
	CategoryTransfer = Category{
		id:    CategoryIDTransfer,
		cType: CategoryTypeImmediate,
		name:  categoryNameTransfer,
	}

	CategoryTimer = Category{
		id:    CategoryIDTimer,
		cType: CategoryTypeScheduled,
		name:  categoryNameTimer,
	}

	CategoryReplication = Category{
		id:    CategoryIDReplication,
		cType: CategoryTypeImmediate,
		name:  categoryNameReplication,
	}

	CategoryVisibility = Category{
		id:    CategoryIDVisibility,
		cType: CategoryTypeImmediate,
		name:  categoryNameVisibility,
	}

	CategoryArchival = Category{
		id:    CategoryIDArchival,
		cType: CategoryTypeScheduled,
		name:  categoryNameArchival,
	}

	CategoryMemoryTimer = Category{
		id:    CategoryIDMemoryTimer,
		cType: CategoryTypeScheduled,
		name:  categoryNameMemoryTimer,
	}

	CategoryOutbound = Category{
		id:    CategoryIDOutbound,
		cType: CategoryTypeImmediate,
		name:  categoryNameOutbound,
	}
)

func NewCategory(id int, cType CategoryType, name string) Category {
	return Category{
		id:    id,
		cType: cType,
		name:  name,
	}
}

func (c Category) ID() int {
	return c.id
}

func (c Category) Name() string {
	return c.name
}

func (c Category) Type() CategoryType {
	return c.cType
}

func (c Category) MarshalText() (text []byte, err error) {
	return []byte(fmt.Sprintf("%s(id:%d, type:%s)", c.name, c.id, c.cType)), nil
}

func (t CategoryType) String() string {
	switch t {
	case CategoryTypeImmediate:
		return "Immediate"
	case CategoryTypeScheduled:
		return "Scheduled"
	default:
		return strconv.Itoa(int(t))
	}
}
