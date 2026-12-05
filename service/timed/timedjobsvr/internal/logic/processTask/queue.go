package processTask

import (
	"context"
	"strings"

	"gitee.com/unitedrhino/core/service/timed/internal/domain"
	"gitee.com/unitedrhino/core/service/timed/internal/repo/relationDB"
	"gitee.com/unitedrhino/share/def"
	"gitee.com/unitedrhino/share/errors"
	"github.com/zeromicro/go-zero/core/logx"
)

func (t ProcessTask) Queue(ctx context.Context, task *domain.TaskInfo) error {
	if task.Queue == nil || !isValidPublishSubject(task.Queue.Topic) {
		// topic 非法属于永久性配置错误,重试无法自愈:报错并将任务置为待停止,由调度器注销;
		// 同时写任务日志留痕,便于后台发现与排查批量停用(历史上曾因 params 被误清空导致全部定时任务自我停用)
		var topic string
		if task.Queue != nil {
			topic = task.Queue.Topic
		}
		err := errors.Parameter.AddMsgf("invalid nats subject: %q", topic)
		logx.WithContext(ctx).Errorf("Queue.Publish invalid subject task:%+v", task)
		e := errors.Fmt(err)
		er := relationDB.NewJobLogRepo(ctx).Insert(ctx, &relationDB.TimedTaskLog{
			GroupCode:  task.GroupCode,
			TaskCode:   task.Code,
			Params:     task.Params,
			ResultCode: e.GetCode(),
			ResultMsg:  e.GetMsg(),
		})
		if er != nil {
			logx.WithContext(ctx).Errorf("Queue.Publish.invalidSubject.Insert err:%v", er)
		}
		uerr := relationDB.NewTaskInfoRepo(ctx).UpdateByFilter(ctx, &relationDB.TimedTaskInfo{Status: def.StatusWaitStop},
			relationDB.TaskFilter{IDs: []int64{task.ID}})
		if uerr != nil {
			logx.WithContext(ctx).Errorf("Queue.Publish.invalidSubject.UpdateByFilter taskID:%v err:%v", task.ID, uerr)
		}
		return err
	}
	err := t.svcCtx.PubJob.Publish(ctx, task.GroupSubType, task.Queue.Topic, []byte(task.Queue.Payload))
	e := errors.Fmt(err)
	er := relationDB.NewJobLogRepo(ctx).Insert(ctx, &relationDB.TimedTaskLog{
		GroupCode:  task.GroupCode,
		TaskCode:   task.Code,
		Params:     task.Params,
		ResultCode: e.GetCode(),
		ResultMsg:  e.GetMsg(),
	})
	if er != nil {
		logx.WithContext(ctx).Errorf("Queue.Publish.Insert err:%v", er)
	}
	return err
}

func isValidPublishSubject(topic string) bool {
	topic = strings.TrimSpace(topic)
	if topic == "" || strings.ContainsAny(topic, " \t\r\n") {
		return false
	}
	parts := strings.Split(topic, ".")
	for _, part := range parts {
		if part == "" {
			return false
		}
		if part == "*" || part == ">" {
			return false
		}
	}
	return true
}
