H259-R23 | Official market event evidence (cumulative R22+R23)

基準：GitHub main 的 R21 H212/H213 與 R20 H190 workflow 指紋已比對；2026-12-15 00:22 #104 尚未執行 R22。此包包含 R22 的必要 production 檔，適用於已裝 R21/R22 的版本。僅覆蓋同路徑 7 個正式檔；tests、說明及 SHA256 清單僅供驗收。不可覆蓋 data/、設定、憑證或 runtime-data。

新增 H190 步驟：R23 bounded official trading status notices (research only)。三個公開 CSV 來源各每日最多一次請求（合計最多 3），不改 H212/H213 原有預算。來源：政府資料開放平臺 11677、48665、11543 所列資源下載網址。原始資料、來源、觀測時間、SHA256 及失敗回執保存到 data/h212/r23_events/。來源逾時、格式不符或空資料不得證明沒有停牌。終止上櫃官方查詢頁尚無已核實的自動下載契約，列 MANUAL_OFFICIAL_QUERY_PENDING。

H212 repair.json 新增 r23_event_governance；以市場、代號及明確事件日期作正向對帳。停復牌通知不等於全日停牌，終止上市事件仍需檢查重新上市/代號重用；不得擅自排除母體。H190 95% 等原有驗收不變。R22 詳細 rows 仍永久保存，stdout 僅摘要避免過長。

驗收：本機 227 項指定回歸/模擬測試全部通過；Python AST、YAML 解析與 ZIP 檔案校驗。舊原始封存唯讀試算共 2128 項缺價（上市373、上櫃1755）；272 個上櫃股票日僅為名冊缺席待核，未取得官方事件封存；正式技術覆蓋率在該測試時點未提供，保持待核。未發出正式交易所請求、未驗證實際 CSV 回應、未部署 GitHub Actions。

安裝：先備份，核對 main 版本；一次覆蓋 7 個 production 檔後 Commit。不要反覆重跑 H190；其 push trigger 已包含新檔。核對 H190 新步驟及 data/h212/repair.json 的 r22_scope_governance、r23_event_governance。來源回執以實際狀態為準。
