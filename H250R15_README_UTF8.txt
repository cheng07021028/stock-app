V191-H250-R15 | 累積 R12～R15 修正包
基準：使用者提供 stock-app-main (3).zip + H250-R14 累積 ZIP。
先備份 main，再確認原始碼與基準相容。依原路徑覆蓋本包正式程式、兩個 .github/workflows YAML、tests/ 測試及 h250_release_manifest.json，提交 main。勿將 .github 目錄遺漏。README/測試紀錄/SHA 清單可留本機。不得覆蓋 runtime-data；本包不含正式推薦、設定、Token 或 Secrets。
R15：接通 H249 永久派工 UI/Worker/最終回執，認領後按確切 Run ID/Attempt 監控；失敗或不明副作用不盲重播。補正 TPEx 精確英文欄位，不採用外資含自營商總計代替排除欄。正式五日門檻不放寬。新增發行清單及獨立原生 Streamlit 驗收。
部署後 Reboot APP，先確認 H162 授權仍通過，再用第17頁手動全啟用工作；查看永久派工ID及遠端狀態。三項績效可分別驗證；比對08/10、重啟回讀。GitHub Actions 選 H250 installed release and unattended read-only acceptance > Run workflow (main)，下載 h250-acceptance artifact 中 H250_acceptance.json 及 JUnit。ACCEPTANCE_PENDING/exit 2 表示證據尚不足，不代表全系統通過。全部14項人工驗收需使用原有全模組（含績效、學習）模式；兩個完整既往工作日的實際排程證據才可通過無人值守門檻。
離線結果：核心 167 passed；擴大回歸 465 passed / 1 failed / 6 skipped / 1 deselected；獨立表格 15 passed / 1 skipped（未安裝 Streamlit）；擴大回歸失敗為 R14 已存在的 H159 來源字串斷言（現行 H156 實際使用函式轉送）。未修改原有測試預期。正式原生 Streamlit 1.59.2、API 真實行情、GitHub 寫入、全14項工作及跨交易日驗收均未實測。
永久佇列限制：例行到期優先；空閒時取一件；最近兩個台灣日期、未取件24小時/3次上限；已開始但結果不明須人工核對。R12 程序內冷卻未升級成跨重啟全域限流。沒有自動取消/重播或改寫不明副作用。GitHub workflow 仍保留例行 soft-fail 通知政策，不能只看綠色圖示判斷工作成功。
