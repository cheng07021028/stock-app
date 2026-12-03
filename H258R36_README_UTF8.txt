V191-H258-R36 | Page10 manual negative observation retry + ESB endpoint diagnostics
基準：stock-app-main (1)(2).zip 加 R30～R35 依序覆蓋。適用已安裝 R35 的專案。
手動查詢每日 NO_TARGET_QUOTES_CONFIRMED 與指定月報待核結果改為一小時後可限量重查。興櫃表單探索失敗改為30分鐘後可重查。自動排程、限流、授權、還原價衝突冷卻維持原值。
興櫃表單支援同源 data-action/data-url/data-api/data-endpoint；拒絕不安全或互相矛盾的候選。第10頁新增選用官方同源資料路徑，僅公開 GET，無憑證、禁止重新導向，仍以原始回應身分、日期與欄位解析驗證。沒有資料請求時明確顯示 SOURCE_DISCOVERY_ONLY 或 NO_NETWORK_QUERY。
安裝：覆蓋本包全部檔案至 R35，提交 main，Reboot APP。第10頁顯示 R36，中央14項仍沿用 R30 版本標籤。首次不需指定興櫃資料路徑。若仍 ESB_FORM_ACTION_UNPROVEN，至官方興櫃個股歷史行情頁，以瀏覽器 F12 Network Fetch/XHR 查詢一檔股票與月份，複製實際 Request URL 的資料路徑（不含 query、Cookie、Headers），在第10頁指定；若接口格式不符，提供該網址（不含敏感參數）與欄位名稱供核對。
測試：175 passed，Python語法通過，版本清單與中央派工防護通過。正式官方接口 DNS 本機無法解析；未正式部署。不能證明實際新增行情，也未處理13筆基準異常及89筆還原價待證。未改原始紀錄、績效分母、正式推薦品質門檻。
