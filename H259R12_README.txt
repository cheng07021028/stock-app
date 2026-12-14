H259-R12 | Current maturity audit + independent research day cohorts
基準：stock-app-main (2)(2).zip + H259-R10 + R10.1 + R11 差異覆蓋。
前置：已安裝 R11；此包不是完整系統或舊版累積包。
正式檔：godpick_h259r12_research_audit.py（新增）、godpick_h259r10_sample_truth.py、godpick_h259r9_learning_center.py。三檔須一起部署。測試、README、SHA 僅驗收用途。
08：原 08 按鈕保留；新增 09 即時到期核對（使用當前本機 H190 官方日曆及行情封存；不重新抓行情）。GitHub 權威核實維持原流程，可能修復本機權威檔。暫停重疊排程後先執行 09；若日曆未核實先到 10 更新原價與 N 日績效，再回 08 執行 09。若有待補週期，使用原有 10 模組正式回補；不可直接修改權威檔。再執行 08 樣本鑑識、03 每日學習重建。下載 H259R12_AI_Learning_Diag.json；恢復排程。
R12 日窗研究描述統計透過既有 experience_profile/research_profile 隨 03 或中央重建保存。非策略訓練，非樣本外驗證；不修改正式權重或 07 前置、17 排程判定。H206/H251 只讀已封存同日摘要，缺資料不聲稱正式漏選。
測試：136 passed, 1 skipped (本機無 pyarrow；無 Streamlit，UI以替身驗證)。未部署正式雲端，未取得14筆原始報酬、官方最新行情或 GitHub 真實歷史。測試使用模擬交易日曆；不可當作實際績效。
