V191-H250-R14 | Central scheduler consistency + selective retry + worker journal

安裝基準：stock-app-main (3).zip + R11；本包累積 R12/R13/R14。先備份 main，確認沒有更晚的修改。覆蓋所列 Python 檔（tests/ 為測試，不需執行於正式網站）。保留中文檔名、目錄與全部正式 runtime-data、Secrets、設定。Commit changes 後 Reboot APP。

R14：恢復 H248 retry_only、同一正式時段最多3次、20分鐘冷卻、僅安全可補跑的工作。17頁新增補跑按鈕與共用診斷欄；Worker 重核資格，空選擇不展開全模組。H249 CAS 工作 journal 接入雲端 Worker：執行前 STARTED、完成後 RETURNED，遠端寫入及回讀失敗時保守停止；同一 slot / 同一手動 run 的未知執行不盲目重播。H159 驗證同一 run/attempt 且遠端 receipt 與當次 history 一致。R12/R13 既有功能保留。

重要限制：H249 手動請求佇列端到端接入（enqueue/claim/drain/finalize）、跨交易日自動復原、跨重啟 GitHub 全域限流冷卻均未在本版啟用。此 journal 非分散式 exactly-once 保證；未確認回執須人工核對，不可強制盲跑。正式 GitHub Worker 額外 journal I/O 尚未量測；正式環境未部署、未使用真實 Token。

驗收：17 頁先檢查授權；有合格項目時按「僅補跑目前符合安全條件的工作」；查對應 Actions run 日誌、H248 欄及永久回執。再分別執行三項10績效更新、重啟並查08/10對帳。沒有符合補跑的項目時，按鈕停用為正確狀態；非交易日遵守原設定。
