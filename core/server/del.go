package server

import (
	"context"

	"github.com/google/uuid"
	"github.com/labstack/echo/v5"
	"go.uber.org/zap"

	"github.com/zilliztech/milvus-backup/app"
	"github.com/zilliztech/milvus-backup/core/apiv1"
	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/log"
	"github.com/zilliztech/milvus-backup/internal/task"
)

// startDeleteFunc validates and submits one delete task into mgr.
type startDeleteFunc func(ctx context.Context, params *cfg.Config, mgr *task.Manager, req app.DeleteBackupRequest) error

// DeleteBackup Delete backup interface
// @Summary Delete backup interface
// @Description Delete a backup with the given name
// @Tags Backup
// @Produce application/json
// @Param request_id header string false "request_id"
// @Param backup_name query string true "backup_name"
// @Success 200 {object} apiv1.DeleteBackupResponse
// @Router /delete [delete]
func (s *Server) handleDeleteBackup(c *echo.Context) error {
	requestID := c.Request().Header.Get("request_id")
	if len(requestID) == 0 {
		requestID = uuid.NewString()
	}

	resp := &apiv1.DeleteBackupResponse{RequestId: requestID}
	backupName := c.QueryParam("backup_name")
	if len(backupName) == 0 {
		resp.Code = backuppb.ResponseCode_Parameter_Error
		resp.Msg = "backup name is required"
		return writeResponse(c, resp)
	}

	reqCtx := c.Request().Context()
	if err := s.config.startDelete(reqCtx, s.params, s.config.taskMgr,
		app.DeleteBackupRequest{TaskID: requestID, BackupName: backupName}); err != nil {
		// Admission refused the request before any task ran, so this log is
		// the failure's only settlement — a started task that fails later logs
		// at its own settlement instead.
		log.Error("delete backup fail",
			zap.String("request_id", requestID),
			zap.String("backup_name", backupName),
			zap.Error(err))
		resp.Code = backuppb.ResponseCode_Fail
		resp.Msg = err.Error()
		return writeResponse(c, resp)
	}

	// v1 exposes no async form: the task runs detached in taskMgr — a client
	// disconnect must not kill a half-done delete — and the handler waits on
	// the request context for its settled outcome.
	snap, err := s.config.taskMgr.Wait(reqCtx, requestID)
	if err != nil {
		return err
	}
	if snap.State != task.StateSucceeded {
		resp.Code = backuppb.ResponseCode_Fail
		if snap.Error != nil {
			resp.Msg = snap.Error.Error()
		}
		return writeResponse(c, resp)
	}

	resp.Code = backuppb.ResponseCode_Success
	resp.Msg = "success"

	return writeResponse(c, resp)
}
