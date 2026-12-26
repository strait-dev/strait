// Centralized icon mapping for orchestration dashboard.
// Maps semantic names to @hugeicons/core-free-icons icon definitions.
// Usage: import { DashboardIcon } from "@/lib/icons";
// Render: <HugeiconsIcon icon={DashboardIcon} size={18} />

// When an icon is already used elsewhere in the app, the alias chosen here
// matches that existing usage to keep a single canonical import per concept.

import {
  AlertCircleIcon as _AlertCircleIcon,
  HelpCircleIcon as _HelpCircleIcon,
  LinkSquare01Icon as _LinkSquare01Icon,
  MoreVerticalIcon as _MoreVerticalIcon,
  SparklesIcon as _SparklesIcon,
  UnfoldMoreIcon as _UnfoldMoreIcon,
  UserIcon as _UserIcon,
  WorkflowSquare06Icon as _WorkflowIcon,
  ZapIcon as _ZapIcon,
  Activity01Icon,
  Add01Icon,
  Alert02Icon,
  ArrowDown01Icon,
  ArrowLeft01Icon,
  ArrowRight01Icon,
  ArrowUpRight01Icon,
  Audit01Icon,
  Briefcase01Icon,
  BubbleChatIcon,
  Building01Icon,
  Calendar03Icon,
  Cancel01Icon,
  ChartIncreaseIcon,
  CheckmarkCircle01Icon,
  Clock01Icon,
  Coins01Icon,
  Copy01Icon,
  Delete02Icon,
  Download01Icon,
  File01Icon,
  Flag02Icon,
  GitBranchIcon,
  Globe02Icon,
  Home07Icon,
  Key01Icon,
  Layers01Icon,
  Link01Icon,
  Logout05Icon,
  Mail01Icon,
  Moon02Icon,
  Notification01Icon,
  PauseIcon,
  PencilEdit02Icon,
  PlayIcon,
  Refresh01Icon,
  Rocket01Icon,
  Search01Icon,
  ServerStack01Icon,
  Settings01Icon,
  Store01Icon,
  Sun01Icon,
  Tag01Icon,
  Tick02Icon,
  UserMultiple02Icon,
  UserMultipleIcon,
  ViewIcon,
} from "@hugeicons/core-free-icons";

// Navigation / layout
export const DashboardIcon = Home07Icon;
export const BriefcaseIcon = Briefcase01Icon;
export const PipelineIcon = GitBranchIcon;
export const WorkflowIcon = _WorkflowIcon;
export const DeploymentIcon = Rocket01Icon;
export const ZapIcon = _ZapIcon;

// Actions
export const PlayActionIcon = PlayIcon;
export const PauseActionIcon = PauseIcon;
export const PlusIcon = Add01Icon;
export const TrashIcon = Delete02Icon;
export const RefreshIcon = Refresh01Icon;
export const CopyIcon = Copy01Icon;
export const SearchIcon = Search01Icon;
export const PencilEditIcon = PencilEdit02Icon;

// Status / feedback
export const AlertIcon = Alert02Icon;
export const XCircleIcon = Cancel01Icon;
export const CheckCircleIcon = CheckmarkCircle01Icon;
export const ResultIcon = Flag02Icon;
export const CheckIcon = Tick02Icon;
export const HelpCircleIcon = _HelpCircleIcon;
export const ClockIcon = Clock01Icon;
export const ActivityIcon = Activity01Icon;
export const ChatIcon = BubbleChatIcon;

// Arrows / navigation
export const ChevronDownIcon = ArrowDown01Icon;
export const ChevronLeftIcon = ArrowLeft01Icon;
export const ChevronRightIcon = ArrowRight01Icon;
export const ArrowUpRightIcon = ArrowUpRight01Icon;

// Content / files
export const FileTextIcon = File01Icon;
export const LayersIcon = Layers01Icon;
export const GlobeIcon = Globe02Icon;
export const WebhookIcon = Link01Icon;
export const TagIcon = Tag01Icon;
export const CalendarIcon = Calendar03Icon;

// Users
export const UserIcon = _UserIcon;
export const UsersIcon = UserMultiple02Icon;

// Visual / theme
export const EyeIcon = ViewIcon;
export const SunIcon = Sun01Icon;
export const MoonIcon = Moon02Icon;

// Security / auth
export const KeyIcon = Key01Icon;
export const LogOutIcon = Logout05Icon;
export const MailIcon = Mail01Icon;
export const BuildingIcon = Building01Icon;

// Infrastructure
export const SettingsOutlineIcon = Settings01Icon;

// Commerce
export const CoinsIcon = Coins01Icon;
export const StoreIcon = Store01Icon;

// Misc
export const MoreVerticalIcon = _MoreVerticalIcon;
export const TrendingUpIcon = ChartIncreaseIcon;
export const AlertCircleIcon = _AlertCircleIcon;
export const LinkSquareIcon = _LinkSquare01Icon;
export const SparklesIcon = _SparklesIcon;
export const UnfoldMoreIcon = _UnfoldMoreIcon;
export const UsersAltIcon = UserMultipleIcon;
export const DownloadIcon = Download01Icon;
export const WorkerIcon = ServerStack01Icon;
export const NotificationIcon = Notification01Icon;
export const AuditIcon = Audit01Icon;
