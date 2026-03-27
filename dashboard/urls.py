from django.urls import path

from . import views

urlpatterns = [
    path('', views.dashboard_page, name='dashboard_page'),
    path('summary', views.summary, name='dashboard_summary'),
    path('open-positions', views.open_positions, name='dashboard_open_positions'),
    path('pnl', views.pnl, name='dashboard_pnl'),
    path('pnl-vol-summary', views.pnl_vol_summary, name='dashboard_pnl_vol_summary'),
    path('trades', views.trades, name='dashboard_trades'),
]
