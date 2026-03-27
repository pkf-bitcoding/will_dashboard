from django.db import models


class AccountStat(models.Model):
    stat_id = models.AutoField(primary_key=True)
    stat_name = models.CharField(max_length=255, db_index=True)
    stat_value = models.FloatField()
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True, db_index=True)

    class Meta:
        db_table = "account_stats"
        constraints = [
            models.UniqueConstraint(
                fields=["stat_name"],
                name="idx_account_stat_name_unique",
            ),
        ]
        indexes = [
            models.Index(fields=["updated_at"], name="idx_account_stat_updated"),
        ]


class PublicMarket(models.Model):
    market_id = models.CharField(max_length=255, primary_key=True)
    condition_id = models.CharField(max_length=66, unique=True, db_index=True)
    question = models.TextField(blank=True, null=True)
    slug = models.CharField(max_length=300, blank=True, null=True, db_index=True)
    event_id = models.CharField(max_length=20, blank=True, null=True)
    yes_token_id = models.CharField(max_length=80, blank=True, null=True)
    no_token_id = models.CharField(max_length=80, blank=True, null=True)
    outcomes = models.JSONField(blank=True, null=True)
    is_financial = models.BooleanField(default=False, db_index=True)
    neg_risk = models.BooleanField(default=False)
    end_date = models.DateTimeField(blank=True, null=True)
    resolution_source = models.CharField(max_length=500, blank=True, null=True)
    image = models.CharField(max_length=500, blank=True, null=True)
    tags_raw = models.JSONField(blank=True, null=True)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "public_markets"


class PublicTrade(models.Model):
    trade_id = models.AutoField(primary_key=True)
    event_id = models.CharField(max_length=200, unique=True, db_index=True)
    transaction_hash = models.CharField(max_length=66, blank=True, null=True, db_index=True)
    market = models.ForeignKey(
        PublicMarket,
        on_delete=models.SET_NULL,
        blank=True,
        null=True,
        related_name="trades",
        db_column="market_id",
    )
    condition_id = models.CharField(max_length=66, blank=True, null=True, db_index=True)
    timestamp = models.DateTimeField(blank=True, null=True, db_index=True)
    maker = models.CharField(max_length=42, blank=True, null=True)
    taker = models.CharField(max_length=42, blank=True, null=True)
    wallet_address = models.CharField(max_length=42, blank=True, null=True, db_index=True)
    side = models.CharField(max_length=4, blank=True, null=True)
    token_id = models.CharField(max_length=80, blank=True, null=True, db_index=True)
    usdc_amount = models.DecimalField(max_digits=18, decimal_places=6, blank=True, null=True)
    token_amount = models.DecimalField(max_digits=18, decimal_places=6, blank=True, null=True)
    price = models.DecimalField(max_digits=10, decimal_places=6, blank=True, null=True)
    fee = models.DecimalField(max_digits=18, decimal_places=6, default=0)
    is_financial = models.BooleanField(default=False, db_index=True)
    outcome_label = models.CharField(max_length=50, blank=True, null=True)
    resolved_outcome = models.CharField(max_length=100, blank=True, null=True)
    symbol = models.CharField(max_length=300, blank=True, null=True, db_index=True)
    raw_maker_asset_id = models.CharField(max_length=80, blank=True, null=True)
    raw_taker_asset_id = models.CharField(max_length=80, blank=True, null=True)
    raw_maker_amount = models.CharField(max_length=30, blank=True, null=True)
    raw_taker_amount = models.CharField(max_length=30, blank=True, null=True)
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = "public_trades"
        indexes = [
            models.Index(
                fields=["wallet_address", "timestamp"],
                name="ix_public_trades_wallet_ts",
            ),
            models.Index(
                fields=["is_financial", "timestamp"],
                name="ix_public_trades_financial_ts",
            ),
        ]
