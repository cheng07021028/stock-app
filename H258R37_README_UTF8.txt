H258-R37 憑證讀取穩定性及第10頁唯讀診斷
基準：最新完整 stock-app-main (1)(2).zip + R31 至 R36 依序覆蓋。僅適用已完整安裝 R36。
安裝：依原路徑覆蓋本包，提交 main，Reboot APP。第10頁按 GitHub 權威唯讀診斷；未通過不可寫入。若 MISSING，檢查同一 APP 的 Settings > Secrets，保持原設定及有效 Token，確認 GITHUB_TOKEN 位於最上層或 [github]。不需要提供 Token。
修正：正式 Streamlit 模組使用 runtime Secrets singleton，避免背景代理覆蓋模組；明確無效憑證仍拒絕回退舊環境值。第10頁增加唯讀診斷與重新載入，BLOCKED 回執含正確中止階段與安全結構資訊。保留三項獨立執行、GitHub 單一權威及 R36 補證。
測試：65 + 25 = 90 passed，160/160 manifest SHA256，中央 R30 release guard PASS。測試使用模擬 Streamlit 和 GitHub，未正式部署，不能證明此次實際憑證缺失原因或修復正式環境。未更改推薦資料或 Secrets。
