V191-H258-R28｜除權息正向事件證據與重複 ID 治理
基準：stock-app-main(5).zip + R27；R27→R28 累積差異包，可由原始 ZIP 或 R27 覆蓋升級。
保留全部既有功能與推薦紀錄，不包含推薦 JSON、Secrets、私人設定、憑證、實際事件資料或 ID 明細。
安裝：解壓後依路徑覆蓋 GitHub main（包括 .github 隱藏目錄），提交全部檔案，Streamlit Reboot APP，再到 17 頁執行 R28 全部14項。
驗證：python godpick_h258r23_deploy_guard.py；正式雲端仍需核對 GitHub Actions、runtime-data 權威狀態與三項歷史績效任務。
除權息：證交所 TWT49U、櫃買中心除權除息計算結果表；僅正向事件回執，核對日期、證券、市場、前一交易日原價及參考價，禁止以參考價替代成交價或由缺報表推定無事件；不直接核准還原價績效，不等於完整股利、分割、減資事件庫。公開資料出版經既有 H190 路徑；真實 API 尚待 worker 驗證。
重複 ID：僅產生離線審查提案，並在權威未核實時提示本機參考衝突；不修改／合併／刪除紀錄，不繞過權威防護。
離線檢查指令：python tools/h258r28_review_ids.py <canonical_records_json> <new_review_output.json>（輸出不得既存；僅供人工審查）。
本機基準：1796 筆，6 組衝突 ID 涉及30筆，24筆可提出 ID 建議，6筆缺日期需人工核對。線上2224筆未取得，不可直接套用本機提案。完整正式除權息事件及股票分割、減資尚待後續實證。
