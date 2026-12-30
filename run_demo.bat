@echo off
chcp 65001 > nul
title LAB DISTRIBUTED GOSSIP & QUORUM SIMULATOR (LECTURE 08)
cd /d "%~dp0"
echo ====================================================================
echo   DANG CHAY MO PHONG GOSSIP & QUORUM SIMULATOR (5 NODES S1..S5)
echo ====================================================================
echo.
python run_demo.py
echo.
echo ====================================================================
echo   DANG CHAY BO KIEM THU TU DONG (UNIT TESTS)
echo ====================================================================
echo.
python test_quorum_gossip.py
echo.
echo ====================================================================
echo   HOAN TAT. NHAN PHIM BAT KY DE DONG CUA SO.
echo ====================================================================
pause > nul
