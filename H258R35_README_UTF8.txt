V191-H258-R35 | Table compatibility hotfix
基準：stock-app-main (1)(2).zip + R30～R34 依序覆蓋。
適用：已安裝 R34 的專案。依原路徑覆蓋、提交 main、Reboot APP。
修改：managed_dataframe / managed_data_editor 直接經既有 render_native 轉接層，避免 _godpick_bypass 傳給原生 Streamlit，保留欄位、排序、篩選、延後套用勾選及完整資料回傳。
原有原生轉接檔一併附上；版本清單新增兩個表格檔案雜湊，中央派工 release 仍維持 R30、Page10 績效功能維持 R34。
驗收：舊版 strict-signature 模擬重現 2 項 TypeError；修正版 28 passed / 1 skipped（容器未安裝 Streamlit）；157 檔 manifest SHA256 一致；中央派工防護 PASS。
尚未正式雲端部署。此版不修改歷史績效 WARNING、行情或 GitHub 權威資料。
