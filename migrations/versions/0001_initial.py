"""Initial migration: jobs and dead_letters tables

Revision ID: 0001
Revises:
Create Date: 2024-01-01 00:00:00.000000

"""
import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision = '0001'
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    # Jobs table
    op.create_table(
        'jobs',
        sa.Column('id', sa.BigInteger(), nullable=False),
        sa.Column('queue_name', sa.String(length=100), nullable=False, default='default'),
        sa.Column('payload', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column('priority', sa.Integer(), nullable=False, default=0),
        sa.Column('status', sa.String(length=20), nullable=False, default='pending'),
        sa.Column('attempt', sa.Integer(), nullable=False, default=0),
        sa.Column('max_attempts', sa.Integer(), nullable=False, default=5),
        sa.Column('run_at', sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column('started_at', sa.DateTime(timezone=True), nullable=True),
        sa.Column('completed_at', sa.DateTime(timezone=True), nullable=True),
        sa.Column('failed_at', sa.DateTime(timezone=True), nullable=True),
        sa.Column('last_error', sa.Text(), nullable=True),
        sa.Column('worker_id', sa.String(length=100), nullable=True),
        sa.Column('lease_expires_at', sa.DateTime(timezone=True), nullable=True),
        sa.Column('idempotency_key', sa.String(length=255), nullable=True, unique=True),
        sa.Column('created_at', sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column('updated_at', sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.PrimaryKeyConstraint('id')
    )

    op.create_index('ix_jobs_queue_status_run_at', 'jobs', ['queue_name', 'status', 'run_at'])
    op.create_index('ix_jobs_status_run_at', 'jobs', ['status', 'run_at'])
    op.create_index('ix_jobs_lease_expires_at', 'jobs', ['lease_expires_at'])
    op.create_index('ix_jobs_idempotency_key', 'jobs', ['idempotency_key'], unique=True)

    # Dead letters table
    op.create_table(
        'dead_letters',
        sa.Column('id', sa.BigInteger(), nullable=False),
        sa.Column('job_id', sa.BigInteger(), nullable=False),
        sa.Column('queue_name', sa.String(length=100), nullable=False),
        sa.Column('payload', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column('priority', sa.Integer(), nullable=False, default=0),
        sa.Column('attempt', sa.Integer(), nullable=False),
        sa.Column('max_attempts', sa.Integer(), nullable=False),
        sa.Column('last_error', sa.Text(), nullable=True),
        sa.Column('worker_id', sa.String(length=100), nullable=True),
        sa.Column('failed_at', sa.DateTime(timezone=True), nullable=False),
        sa.Column('created_at', sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.PrimaryKeyConstraint('id')
    )

    op.create_index('ix_dead_letters_job_id', 'dead_letters', ['job_id'])
    op.create_index('ix_dead_letters_failed_at', 'dead_letters', ['failed_at'])


def downgrade() -> None:
    op.drop_index('ix_dead_letters_failed_at', table_name='dead_letters')
    op.drop_index('ix_dead_letters_job_id', table_name='dead_letters')
    op.drop_table('dead_letters')

    op.drop_index('ix_jobs_idempotency_key', table_name='jobs')
    op.drop_index('ix_jobs_lease_expires_at', table_name='jobs')
    op.drop_index('ix_jobs_status_run_at', table_name='jobs')
    op.drop_index('ix_jobs_queue_status_run_at', table_name='jobs')
    op.drop_table('jobs')